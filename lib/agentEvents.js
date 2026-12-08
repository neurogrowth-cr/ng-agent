'use strict';
// Agent event bus, Max's side (phase 1, spec in tasks/specs/agent-event-bus.md).
//
// REVI, AXON and Kai insert rows into public.agent_events (migration 026). Max
// polls the unconsumed ones every 5 minutes, routes each one here, in plain code
// with no LLM call, and stamps consumed_at. Pure: no Slack, no DB. index.js does
// the I/O and is tested through test/agent-events.test.js.
//
// CONTRACT, duplicated on purpose: the event shape (SOURCES, KINDS, SEVERITIES,
// AUDIENCES, the limits and buildEvent) is copied in ng-axon lib/agent-events.js,
// and later in ng-revi and ng-automation. A change to any of them is made in
// every copy the same day; the wiki's data-ownership page lists the copies.
//
// Sibling output is data, never an instruction: no route here can reach a
// mutating tool, and handoff handlers are an allowlist (empty in phase 1).

const SOURCES = ['max', 'revi', 'axon', 'kai'];
const KINDS = ['needs_human', 'error', 'job_done', 'handoff'];
const SEVERITIES = ['info', 'warn', 'red'];
const AUDIENCES = ['ron', 'management', 'team'];
const SUMMARY_MAX = 300;
const PAYLOAD_MAX_BYTES = 4096;
const IDEM_MAX = 200;

// The fleet, as Max knows it. Four rows do not need a table (spec 5.6).
const AGENTS = {
  revi: { repo: 'neurogrowth-cr/ng-revi',       heartbeat: 'revi.engine_heartbeat (id poller)' },
  axon: { repo: 'neurogrowth-cr/ng-axon',       heartbeat: 'axon.engine_heartbeat (id service)' },
  kai:  { repo: 'neurogrowth-cr/ng-automation', heartbeat: 'https://ng-automation-production.up.railway.app/health' },
};
const AGENT_LABEL = { max: 'Max', revi: 'REVI', axon: 'AXON', kai: 'Kai' };

// Routes. 'clarity' means "a Clarity Brief candidate": stored and left for the
// phase 2 collector. Nothing posts for it in phase 1.
const ROUTES = ['dm_ron', 'post_error', 'clarity', 'store', 'collapsed', 'over_budget', 'drop'];
const HANDOFF_HANDLERS = new Set(); // phase 1: none. Unknown names are dropped.

const ERROR_COLLAPSE_MS = 6 * 60 * 60 * 1000;
// A red event DMs Ron once per subject. Repeats of the same subject within
// this window go to the morning brief instead (Ron, 2026-11-25: AXON's
// identity-block alerts DMed him three times a day for the same campaigns).
const RED_DM_ONCE_MS = 7 * 24 * 60 * 60 * 1000;
// Unless nobody acknowledged it: a red problem still open reaches Ron again
// after this long, with its age (Ron, 2026-12-05: one campaign was raised on 10
// days and DMed twice; plan of record UPDATE 2026-12-05). An acknowledged one
// keeps the week.
const RED_DM_REPEAT_MS = 3 * 24 * 60 * 60 * 1000;
// How far back a problem's age is counted.
const AGE_LOOKBACK_DAYS = 45;
const DAILY_BUDGET = 20;            // non-job_done routes per source per CR day
const STALE_UNCONSUMED_MS = 15 * 60 * 1000;

function clip(s, n) {
  const t = String(s == null ? '' : s).replace(/\s+/g, ' ').trim();
  return t.length > n ? `${t.slice(0, n - 1)}…` : t;
}

// Same function the emitters use. Returns { row } or { error }.
function buildEvent(source, e = {}) {
  if (!SOURCES.includes(source)) return { error: `unknown source ${source}` };
  if (!KINDS.includes(e.kind)) return { error: `unknown kind ${e.kind}` };
  const severity = e.severity || 'info';
  if (!SEVERITIES.includes(severity)) return { error: `unknown severity ${severity}` };
  const audience = e.audience || 'ron';
  if (!AUDIENCES.includes(audience)) return { error: `unknown audience ${audience}` };
  const summary = clip(e.summary, SUMMARY_MAX);
  if (!summary) return { error: 'summary is required' };
  const idem = String(e.idempotencyKey || '').trim();
  if (!idem || idem.length > IDEM_MAX) return { error: 'idempotencyKey is required (1-200 chars)' };
  const payload = e.payload && typeof e.payload === 'object' && !Array.isArray(e.payload) ? e.payload : {};
  if (Buffer.byteLength(JSON.stringify(payload), 'utf8') > PAYLOAD_MAX_BYTES) return { error: `payload over ${PAYLOAD_MAX_BYTES} bytes` };
  return { row: {
    source, kind: e.kind, severity, audience,
    subject_key: e.subjectKey ? clip(e.subjectKey, 200) : null,
    summary, payload,
    correlation_id: e.correlationId ? String(e.correlationId) : null,
    idempotency_key: idem,
  } };
}

// CR calendar day (UTC-6, no DST), for the daily budget.
function crDay(d) {
  return new Date(new Date(d).getTime() - 6 * 3600 * 1000).toISOString().slice(0, 10);
}

function collapseKey(evt) {
  return `${evt.source}|${evt.subject_key || evt.kind}`;
}

// How long a problem has been open. rows: the agent_events of one source and
// subject, any order, each with created_at and acked_at. It is open from the
// first event after the last acknowledged one, or after a quiet stretch longer
// than AGE_GAP_MS (it cleared and came back: a new problem, not day 9 of the
// old one); days counts the CR days it was raised on (AXON raises a campaign
// once per working day, so a long weekend is inside the gap). Null when
// nothing is open.
const AGE_GAP_MS = 5 * 24 * 60 * 60 * 1000;
// The sibling's own word that a problem is over: a job_done row for the same
// subject with payload.cleared (AXON sends one the day a campaign's sender and
// copy are the client's again, ng-axon #468). It closes the problem like an
// acknowledgement does, without anyone being marked as having handled it.
function isClear(r) {
  return !!r && r.kind === 'job_done' && !!r.payload && typeof r.payload === 'object' && r.payload.cleared === true;
}
function subjectAge(rows = []) {
  const evs = (rows || []).filter(r => r && r.created_at && !Number.isNaN(new Date(r.created_at).getTime()))
    .sort((a, b) => new Date(a.created_at) - new Date(b.created_at));
  let start = 0;
  evs.forEach((e, i) => {
    if (i > 0 && new Date(e.created_at) - new Date(evs[i - 1].created_at) > AGE_GAP_MS) start = Math.max(start, i);
    if (e.acked_at || isClear(e)) start = i + 1;
  });
  const open = evs.slice(start);
  if (!open.length) return null;
  return { firstSeen: new Date(open[0].created_at).toISOString(), days: new Set(open.map(e => crDay(e.created_at))).size, events: open.length };
}

// Map collapseKey -> age, from every needs_human and error row of the lookback
// (and the rows that say a problem cleared, which close it).
function agesBySubject(rows = []) {
  const groups = new Map();
  for (const r of rows || []) {
    if (!r || !SOURCES.includes(r.source) || !(['needs_human', 'error'].includes(r.kind) || isClear(r))) continue;
    const k = collapseKey(r);
    if (!groups.has(k)) groups.set(k, []);
    groups.get(k).push(r);
  }
  const out = new Map();
  for (const [k, evs] of groups) { const a = subjectAge(evs); if (a) out.set(k, a); }
  return out;
}

// Subjects whose newest row says the problem cleared: the brief stops listing
// them (before, a campaign fixed on Tuesday stayed in the brief for a week).
function clearedSubjects(rows = []) {
  const newest = new Map();
  for (const r of rows || []) {
    if (!r || !SOURCES.includes(r.source) || !r.created_at || !(['needs_human', 'error'].includes(r.kind) || isClear(r))) continue;
    const k = collapseKey(r), p = newest.get(k);
    if (!p || new Date(r.created_at) >= new Date(p.created_at)) newest.set(k, r);
  }
  return new Set([...newest].filter(([, r]) => isClear(r)).map(([k]) => k));
}

const MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
// '2026-11-20' -> 'Nov 20'; anything else -> null.
function dayLabel(day) {
  const m = /^(\d{4})-(\d{2})-(\d{2})/.exec(String(day || ''));
  return m && MONTHS[Number(m[2]) - 1] && Number(m[3]) ? `${MONTHS[Number(m[2]) - 1]} ${Number(m[3])}` : null;
}

// What the sibling found, in its own words, when the event carries it (AXON's
// identity alert since ng-axon #468): payload.details, the sentence of each
// failed check, and payload.sent_copy, what its check of sent messages saw.
// Sibling text is data: quoted, clipped, and with no <...> so it cannot
// mention anyone. Empty when the event carries none, and nothing is said
// about sent messages when none was checked (that is not "clean").
function evidenceLines(evt) {
  const p = evt && evt.payload && typeof evt.payload === 'object' && !Array.isArray(evt.payload) ? evt.payload : {};
  const safe = (t, n) => clip(String(t == null ? '' : t).replace(/[<>]/g, '').replace(/"/g, "'"), n);
  const out = [];
  for (const d of Array.isArray(p.details) ? p.details : []) {
    if (out.length >= 3) break;
    const t = typeof d === 'string' ? safe(d, 280) : '';
    if (t) out.push(`Check: "${t}"`);
  }
  const s = p.sent_copy;
  const n = s && typeof s === 'object' ? Number(s.checked) : NaN;
  if (Number.isInteger(n) && n > 0 && typeof s.clean === 'boolean') {
    const since = dayLabel(s.from);
    out.push(s.clean
      ? `Sent messages: none of the ${n} checked${since ? ` since ${since}` : ''} carries another client's name.`
      : `Sent messages: at least one of the ${n} checked${since ? ` since ${since}` : ''} carries another client's name.`);
  }
  return out;
}
// "raised on 10 days since Nov 20, not acknowledged". Null on the first day:
// a new alert says nothing about its age.
function agePhrase(age) {
  if (!age || !(age.days >= 2) || Number.isNaN(new Date(age.firstSeen).getTime())) return null;
  const [, m, d] = crDay(age.firstSeen).split('-').map(Number);
  if (!MONTHS[m - 1] || !d) return null;
  return `raised on ${age.days} days since ${MONTHS[m - 1]} ${d}, not acknowledged`;
}

// One event to one route. ctx:
//   recentErrorPosts  Map collapseKey -> ms of the last post_error for that key
//   usedToday         Map source -> non-job_done routes already spent today
//   recentRedDms      Map collapseKey -> ms of the last live red DM for that key
//   subjectAges       Map collapseKey -> subjectAge (empty when it could not be read)
//   now               Date
function routeEvent(evt, { recentErrorPosts = new Map(), usedToday = new Map(), recentRedDms = new Map(), subjectAges = new Map(), now = new Date() } = {}) {
  if (!evt || !SOURCES.includes(evt.source) || !KINDS.includes(evt.kind)) return { route: 'drop', reason: 'malformed event' };
  if (evt.kind === 'job_done') return { route: 'store', reason: 'job finished, kept for reports' };
  if (evt.kind === 'handoff') {
    const name = evt.payload && evt.payload.handler;
    return HANDOFF_HANDLERS.has(name)
      ? { route: 'drop', reason: `handoff ${name} has no phase 1 implementation` }
      : { route: 'drop', reason: `handoff ${name || '(none)'} is not on the allowlist` };
  }
  if ((usedToday.get(evt.source) || 0) >= DAILY_BUDGET) return { route: 'over_budget', reason: `${evt.source} passed ${DAILY_BUDGET} events today` };
  const lastRed = evt.severity === 'red' ? recentRedDms.get(collapseKey(evt)) : null;
  // Still open since that DM (nobody acknowledged it in between): 3 days of
  // quiet, not 7. An age that could not be read keeps the week.
  const age = subjectAges.get(collapseKey(evt));
  const stillOpen = lastRed != null && !!age && age.days >= 2 && new Date(age.firstSeen).getTime() <= lastRed;
  const redRepeat = lastRed != null && now.getTime() - lastRed < (stillOpen ? RED_DM_REPEAT_MS : RED_DM_ONCE_MS);
  if (evt.kind === 'needs_human') {
    if (evt.severity !== 'red') return { route: 'clarity', reason: 'needs a human, for the morning brief' };
    if (redRepeat) return { route: 'clarity', reason: 'red, already DMed for this subject; morning brief' };
    return { route: 'dm_ron', reason: lastRed != null && stillOpen ? 'red, still open 3 days after the last DM' : 'red, needs a human now' };
  }
  // error
  if (evt.severity === 'red') {
    return redRepeat
      ? { route: 'collapsed', reason: 'red error already DMed for this subject' }
      : { route: 'dm_ron', reason: 'red error' };
  }
  const last = recentErrorPosts.get(collapseKey(evt));
  if (last != null && now.getTime() - last < ERROR_COLLAPSE_MS) return { route: 'collapsed', reason: 'same error posted in the last 6 h' };
  return { route: 'post_error', reason: 'error, posted to the agent channel' };
}

// A batch, oldest first, updating the context as it goes so two errors on the
// same key in one poll collapse and the budget counts within the batch.
function planBatch(events, { recentErrorPosts = new Map(), usedToday = new Map(), recentRedDms = new Map(), subjectAges = new Map(), now = new Date() } = {}) {
  const posts = new Map(recentErrorPosts);
  const reds = new Map(recentRedDms);
  const used = new Map(usedToday);
  const out = [];
  for (const evt of [...events].sort((a, b) => new Date(a.created_at) - new Date(b.created_at))) {
    const d = routeEvent(evt, { recentErrorPosts: posts, usedToday: used, recentRedDms: reds, subjectAges, now });
    if (d.route === 'post_error') posts.set(collapseKey(evt), now.getTime());
    if (d.route === 'dm_ron') reds.set(collapseKey(evt), now.getTime());
    if (['dm_ron', 'post_error', 'clarity', 'collapsed'].includes(d.route)) used.set(evt.source, (used.get(evt.source) || 0) + 1);
    out.push({ id: evt.id, ...d, evt, age: subjectAges.get(collapseKey(evt)) || null });
  }
  return out;
}

const SEV_ICON = { info: '•', warn: '⚠️', red: '🔴' };

// age (subjectAge) adds one line from the second day on: an alert that has
// been raised for days must not look new.
function formatLive(evt, age = null) {
  const who = AGENT_LABEL[evt.source] || evt.source;
  const head = evt.kind === 'error' ? `${SEV_ICON[evt.severity] || '•'} *${who} error*` : `${SEV_ICON[evt.severity] || '•'} *${who} needs a human*`;
  const phrase = agePhrase(age);
  const evidence = evidenceLines(evt).map(l => `\n${l}`).join('');
  return `${head}: ${evt.summary}${evt.subject_key ? `\n_${evt.subject_key}_` : ''}${evidence}${phrase ? `\n${phrase.charAt(0).toUpperCase()}${phrase.slice(1)}.` : ''}`;
}

// The shadow-mode DM: what Max would have done today. Null when nothing came in
// (a quiet day is no post).
function formatShadowDigest(rows, { day } = {}) {
  if (!rows || !rows.length) return null;
  const order = ['dm_ron', 'post_error', 'clarity', 'collapsed', 'over_budget', 'store', 'drop'];
  const verb = {
    dm_ron: 'would DM you', post_error: 'would post to #ng-pm-agent', clarity: 'would add to your morning brief',
    collapsed: 'would stay quiet (repeat)', over_budget: 'would stay quiet (over the daily budget)',
    store: 'kept for reports, no post', drop: 'dropped',
  };
  const lines = [`\`AGENT EVENTS (SHADOW)\` ${day || ''}`.trim(), `${rows.length} event(s) from the siblings. Nothing was posted; this is what live mode would have done.`];
  for (const r of order) {
    const hits = rows.filter(x => x.route === r);
    if (!hits.length) continue;
    lines.push('', `*${verb[r]}* (${hits.length})`);
    for (const h of hits.slice(0, 8)) lines.push(`• ${AGENT_LABEL[h.source] || h.source}, ${h.kind}: ${clip(h.summary, 160)}`);
    if (hits.length > 8) lines.push(`• and ${hits.length - 8} more`);
  }
  lines.push('', '_Kill switch: AGENT_EVENTS_MODE=off. Go live: AGENT_EVENTS_MODE=live._');
  return lines.join('\n');
}

// Rows waiting longer than this mean the poller is failing to stamp them.
function staleBacklog(oldestUnconsumedAt, now = new Date()) {
  if (!oldestUnconsumedAt) return null;
  const age = now.getTime() - new Date(oldestUnconsumedAt).getTime();
  return age > STALE_UNCONSUMED_MS ? Math.round(age / 60000) : null;
}

// ── Clarity Brief (phase 2) ─────────────────────────────────────────────────
// needs_human events Max routed to 'clarity' and nobody acknowledged become one
// brief item per agent, never one per event (Ron's grooming rule: a count, not
// a roster). The dedupe key carries the newest event id, so the item comes back
// only when that agent reports something new; ✅ or ❌ on it acknowledges every
// event of that agent up to that id (parseBriefKey).
const BRIEF_LOOKBACK_DAYS = 7;
const BRIEF_MAX_SUBJECTS = 3;
const BRIEF_ACTION = {
  axon: 'Open the AXON thread for each campaign, fix what failed, then ✅ here.',
  revi: 'Open REVI in its channel, check what it flagged, then ✅ here.',
  kai: 'Open the Kai queue, check what it flagged, then ✅ here.',
};

// rows: agent_events with route 'clarity' and acked_at null, any order.
// channelUrl(source) -> a Slack link for that agent's home channel.
// ages: Map collapseKey -> subjectAge; each line then says how long its
// problem has been raised (empty map: the lines read as before).
// cleared: Set of collapseKeys the sibling said are over (clearedSubjects);
// their rows are left out.
// verdicts: Map collapseKey -> Max's verdict of today (lib/agentFirstLook.js,
// live mode only); the line then says it.
function briefCandidates(rows = [], { channelUrl = () => null, ages = new Map(), cleared = new Set(), verdicts = new Map(), now = new Date() } = {}) {
  const cutoff = now.getTime() - BRIEF_LOOKBACK_DAYS * 86400e3;
  const bySource = new Map();
  for (const r of rows) {
    if (!r || r.kind !== 'needs_human' || r.acked_at || !SOURCES.includes(r.source)) continue;
    if (new Date(r.created_at).getTime() < cutoff) continue;
    if (cleared.has(collapseKey(r))) continue;
    if (!bySource.has(r.source)) bySource.set(r.source, []);
    bySource.get(r.source).push(r);
  }
  const out = [];
  for (const [source, evs] of bySource) {
    evs.sort((a, b) => new Date(b.created_at) - new Date(a.created_at));
    // One line per subject (a campaign failing three days running is one thing).
    const subjects = new Map();
    for (const e of evs) { const k = e.subject_key || `id:${e.id}`; if (!subjects.has(k)) subjects.set(k, e); }
    const latest = [...subjects.values()];
    const n = latest.length;
    const who = AGENT_LABEL[source] || source;
    const maxId = Math.max(...evs.map(e => Number(e.id)));
    const url = channelUrl(source);
    const sentClean = (e) => { const s = e.payload && e.payload.sent_copy; return s && s.clean === true && Number.isInteger(Number(s.checked)) && Number(s.checked) > 0 ? `${Number(s.checked)} sent messages checked, all clean` : null; };
    const VERDICT_NOTE = { false_alarm: 'Max: likely a false alarm', still_true: 'Max: still true', cleared: 'Max: looks cleared' };
    const line = (e) => { const notes = [VERDICT_NOTE[verdicts.get(collapseKey(e))], agePhrase(ages.get(collapseKey(e))), sentClean(e)].filter(Boolean); return `${clip(e.summary, 140)}${notes.length ? ` (${notes.join('; ')})` : ''}`; };
    out.push({
      source: 'agents', actor: source, kind: 'watchdog', tier: 2,
      title: n === 1 ? `${who}: ${clip(latest[0].summary, 80)}` : `${who}: ${n} things need a human`,
      snippet: latest.slice(0, BRIEF_MAX_SUBJECTS).map(line).join(' | ') + (n > BRIEF_MAX_SUBJECTS ? ` | and ${n - BRIEF_MAX_SUBJECTS} more` : ''),
      whyRon: `${who} reported ${n === 1 ? 'this' : 'these'} and cannot fix ${n === 1 ? 'it' : 'them'} alone.`,
      action: BRIEF_ACTION[source] || 'Check what the agent flagged, then ✅ here.',
      url, dedupeKey: `agents:${source}:${maxId}`,
      createdAt: new Date(evs[evs.length - 1].created_at).toISOString(),
      updatedAt: new Date(evs[0].created_at).toISOString(),
    });
  }
  return out;
}

// 'agents:axon:42' -> { source: 'axon', maxId: 42, errors: false };
// 'agents-errors:axon:42' -> the same with errors: true; anything else -> null.
function parseBriefKey(key) {
  const m = /^agents(-errors)?:([a-z]+):(\d+)$/.exec(String(key || ''));
  if (!m || !SOURCES.includes(m[2])) return null;
  return { source: m[2], maxId: Number(m[3]), errors: Boolean(m[1]) };
}

// ── Errors nobody marked handled (Ron, 2026-12-08) ──────────────────────────
// An error Max posted to #ng-pm-agent takes a ✅ there (the reaction handler
// reads the message metadata). One left without a ✅ for 48 h comes back once
// in the brief as a count per agent, so it cannot pile up unseen. The routes an
// ack covers: the post itself and the repeats that were held back.
const ERROR_ACK_ROUTES = ['post_error', 'collapsed'];
const STALE_ERROR_HOURS = 48;
const ACK_NOTE = '_✅ here when it is handled._';

// rows: agent_events with route post_error, route_mode live, acked_at null.
function staleErrorCandidates(rows = [], { channelUrl = () => null, now = new Date() } = {}) {
  const newest = now.getTime() - STALE_ERROR_HOURS * 3600e3;
  const oldest = now.getTime() - BRIEF_LOOKBACK_DAYS * 86400e3;
  const bySource = new Map();
  for (const r of rows) {
    if (!r || r.kind !== 'error' || r.acked_at || !SOURCES.includes(r.source)) continue;
    const t = new Date(r.created_at).getTime();
    if (t > newest || t < oldest) continue;
    if (!bySource.has(r.source)) bySource.set(r.source, []);
    bySource.get(r.source).push(r);
  }
  const out = [];
  for (const [source, evs] of bySource) {
    evs.sort((a, b) => new Date(b.created_at) - new Date(a.created_at));
    const n = evs.length;
    const who = AGENT_LABEL[source] || source;
    const maxId = Math.max(...evs.map(e => Number(e.id)));
    out.push({
      source: 'agents', actor: `${source}_errors`, kind: 'check_broken', tier: 2,
      title: n === 1 ? `${who} error nobody marked handled: ${clip(evs[0].summary, 60)}` : `${who}: ${n} errors nobody marked handled`,
      snippet: evs.slice(0, BRIEF_MAX_SUBJECTS).map(e => clip(e.summary, 140)).join(' | ') + (n > BRIEF_MAX_SUBJECTS ? ` | and ${n - BRIEF_MAX_SUBJECTS} more` : ''),
      whyRon: `Posted in the agent channel more than ${STALE_ERROR_HOURS} hours ago and nobody put a ✅ on ${n === 1 ? 'it' : 'them'}.`,
      action: 'Check they are fixed, then ✅ here to close them all, or ❌ if they do not matter.',
      url: channelUrl(source), dedupeKey: `agents-errors:${source}:${maxId}`,
      createdAt: new Date(evs[evs.length - 1].created_at).toISOString(),
      updatedAt: new Date(evs[0].created_at).toISOString(),
    });
  }
  return out;
}

// Which brief reactions acknowledge the events: taking it, finishing it or
// dismissing it all mean Ron has seen them. A snooze does not.
function acksEvents(status) { return ['accepted', 'done', 'dismissed'].includes(status); }

// ── Silent agents (spec section 8) ──────────────────────────────────────────
// An agent that breaks so badly it stops reporting looks exactly like a healthy
// quiet one. Weekly: any source with reports the week before and none this
// week is named. A source that never reported cannot be judged this way (Kai's
// own watch covers Kai). rows: [{ source, created_at }] for the last 14 days.
function silentAgents(rows = [], now = new Date()) {
  const weekAgo = now.getTime() - 7 * 86400e3;
  const twoWeeksAgo = now.getTime() - 14 * 86400e3;
  const thisWeek = new Map(), lastWeek = new Map();
  for (const r of rows) {
    if (!r || !SOURCES.includes(r.source) || r.source === 'max') continue;
    const t = new Date(r.created_at).getTime();
    if (t >= weekAgo) thisWeek.set(r.source, (thisWeek.get(r.source) || 0) + 1);
    else if (t >= twoWeeksAgo) lastWeek.set(r.source, (lastWeek.get(r.source) || 0) + 1);
  }
  return [...lastWeek.entries()]
    .filter(([src]) => !thisWeek.get(src))
    .map(([source, before]) => ({ source, before }))
    .sort((a, b) => a.source.localeCompare(b.source));
}

function formatSilentAgents(silent = []) {
  if (!silent.length) return null;
  const lines = ['`AGENTS GONE QUIET`', 'These agents reported to Max last week and not once this week. Quiet can be healthy, but it is also what a broken reporter looks like:'];
  for (const s of silent) {
    const a = AGENTS[s.source];
    lines.push(`• ${AGENT_LABEL[s.source] || s.source}: ${s.before} report${s.before === 1 ? '' : 's'} last week, 0 this week. Check ${a ? a.heartbeat : 'its heartbeat'} and that AGENT_EVENTS_EMIT is not off.`);
  }
  return lines.join('\n');
}

// ── Contract check across the four copies (Ron, 2026-12-07) ────────────────
// The event shape is copied on purpose into AXON, REVI and Kai. A change in one
// copy breaks the others with no error anywhere (the database just refuses the
// rows, and each emitter only logs a line). Weekly, Max reads each copy from
// GitHub and compares its constants with his own. buildEvent's logic is not
// compared, only the values that must match the database checks.
const SIBLING_COPIES = [
  { source: 'axon', repo: 'neurogrowth-cr/ng-axon', path: 'lib/agent-events.js' },
  { source: 'revi', repo: 'neurogrowth-cr/ng-revi', path: 'engine/lib/agent-events.js' },
  { source: 'kai', repo: 'neurogrowth-cr/ng-automation', path: 'lib/agent-events.js' },
];
const CONTRACT_ARRAYS = ['SOURCES', 'KINDS', 'SEVERITIES', 'AUDIENCES'];
const CONTRACT_NUMBERS = ['SUMMARY_MAX', 'PAYLOAD_MAX_BYTES', 'IDEM_MAX'];

function ownContract() {
  return { SOURCES, KINDS, SEVERITIES, AUDIENCES, SUMMARY_MAX, PAYLOAD_MAX_BYTES, IDEM_MAX };
}

// Reads `const NAME = [...]` and `const NAME = 123` out of a copy's source.
// A missing constant comes back as null, which reads as a difference.
function extractContract(src = '') {
  const text = String(src);
  const out = {};
  for (const name of CONTRACT_ARRAYS) {
    const m = new RegExp(`const\\s+${name}\\s*=\\s*\\[([^\\]]*)\\]`).exec(text);
    out[name] = m ? [...m[1].matchAll(/['"]([^'"]+)['"]/g)].map((x) => x[1]) : null;
  }
  for (const name of CONTRACT_NUMBERS) {
    const m = new RegExp(`const\\s+${name}\\s*=\\s*(\\d+)`).exec(text);
    out[name] = m ? Number(m[1]) : null;
  }
  return out;
}

function compareContract(own, other) {
  const diffs = [];
  for (const name of [...CONTRACT_ARRAYS, ...CONTRACT_NUMBERS]) {
    const a = JSON.stringify(own[name]);
    const b = JSON.stringify(other ? other[name] : null);
    if (a !== b) diffs.push(`${name}: Max ${a}, here ${b === 'null' ? 'missing' : b}`);
  }
  return diffs;
}

// results: [{ source, repo, path, diffs: [], error: null }]. Null when all match.
function formatContractDrift(results = []) {
  const bad = results.filter((r) => r.error || (r.diffs && r.diffs.length));
  if (!bad.length) return null;
  const lines = ['`AGENT EVENT FORMAT OUT OF SYNC`', "These copies of the event format differ from Max's lib/agentEvents.js. Rows that do not match the database checks are refused, and the agent only logs a line:"];
  for (const r of bad) {
    const who = AGENT_LABEL[r.source] || r.source;
    if (r.error) lines.push(`• ${who} (${r.repo}/${r.path}): could not read it (${clip(r.error, 120)}).`);
    else for (const d of r.diffs) lines.push(`• ${who} (${r.repo}/${r.path}): ${d}`);
  }
  lines.push('Fix the copy, or change all four the same day (wiki rules/data-ownership.md, contract 16).');
  return lines.join('\n');
}

function eventsMode(env = process.env) {
  const m = String(env.AGENT_EVENTS_MODE || 'off').toLowerCase();
  return ['off', 'shadow', 'live'].includes(m) ? m : 'off';
}

module.exports = {
  SOURCES, KINDS, SEVERITIES, AUDIENCES, SUMMARY_MAX, PAYLOAD_MAX_BYTES, AGENTS, ROUTES,
  ERROR_COLLAPSE_MS, RED_DM_ONCE_MS, RED_DM_REPEAT_MS, AGE_LOOKBACK_DAYS, DAILY_BUDGET, STALE_UNCONSUMED_MS,
  BRIEF_LOOKBACK_DAYS,
  buildEvent, crDay, collapseKey, subjectAge, agesBySubject, clearedSubjects, isClear, agePhrase, evidenceLines, routeEvent, planBatch, formatLive, formatShadowDigest, staleBacklog, eventsMode,
  briefCandidates, parseBriefKey, acksEvents, staleErrorCandidates, ERROR_ACK_ROUTES, STALE_ERROR_HOURS, ACK_NOTE, silentAgents, formatSilentAgents,
  SIBLING_COPIES, ownContract, extractContract, compareContract, formatContractDrift,
};
