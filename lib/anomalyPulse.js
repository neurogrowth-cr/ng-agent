// Daily business pulse: turns the anomaly detector's readings into ONE plain
// message per person instead of one technical DM per metric.
//
// Why (2026-12-18, Ron): 483 anomaly DMs in 7 months, on 182 of 224 days.
// Almost half were good news dressed as alarms, 303 were the same fact
// repeated on consecutive days, and one event (two sales) arrived as three
// alerts. Only 28 were bad, strong and new. The rules here:
//   1. One message a day per person; nothing new means no message.
//   2. One line per fact: related metrics share a group line.
//   3. Say it once: an episode that continues is recorded, not re-sent. It
//      comes back only when a bad one gets worse or returns to normal.
//   4. Good news and things to watch are separate sections.
//   5. A higher bar to OPEN an episode (2 sigma plus a minimum real change),
//      a lower bar to STAY in one (1.5 sigma) so a reading that wobbles around
//      the line does not open and close every day.
//   6. No sigmas or baselines in the message. The math stays in the stored
//      agent_knowledge row (anomaly:<metric>:<date>).
//
// Pure: no Slack, no DB. index.js owns the I/O and the cron.

const OPEN_BAR  = 2;    // sigmas to open a new episode
const STAY_BAR  = 1.5;  // sigmas to stay in one that was open yesterday
const WORSE_BY  = 1;    // sigmas a bad episode must grow in a day to be re-sent

const GROUPS = {
  sales:    { en: 'Sales',           es: 'Ventas',
              checkEn: 'Check which deals are open and what stalled them.',
              checkEs: 'Revisar qué negocios siguen abiertos y qué los frenó.' },
  pipeline: { en: 'Pipeline',        es: 'Pipeline',
              checkEn: 'Check lead sources and whether every lead is being reached.',
              checkEs: 'Revisar las fuentes de leads y si se está contactando a cada lead.' },
  calls:    { en: 'Calls',           es: 'Llamadas',
              checkEn: 'Check reminders and who did not show.',
              checkEs: 'Revisar los recordatorios y quién no se presentó.' },
  ads:      { en: 'Ad cost',         es: 'Costo de pauta',
              checkEn: 'Check which ad or campaign moved the cost.',
              checkEs: 'Revisar qué anuncio o campaña movió el costo.' },
  speed:    { en: 'Delivery speed',  es: 'Velocidad de entrega',
              checkEn: 'Check which clients are holding the average up.',
              checkEs: 'Revisar qué clientes están subiendo el promedio.' },
  risk:     { en: 'Clients at risk', es: 'Clientes en riesgo',
              checkEn: 'Check who is stuck and who owns the next step.',
              checkEs: 'Revisar quién está detenido y quién tiene el siguiente paso.' },
};
const GROUP_ORDER = ['sales', 'pipeline', 'calls', 'ads', 'speed', 'risk', 'other'];

// better: which direction is good news. fmt: how the number reads.
// minDelta: the smallest real change (value vs normal) that may open an
// episode, so one sale on a quiet day is not an "anomaly".
// Keys mirror METRIC_REGISTRY in index.js (test/anomaly-pulse-wiring.test.js).
const METRICS = {
  meta_form_cpl_today:         { group: 'ads',      better: 'lower',  fmt: 'money2',
    en: 'each form lead cost {v} today',                         es: 'cada lead de formulario costó {v} hoy' },
  meta_cac_today:              { group: 'ads',      better: 'lower',  fmt: 'money',
    en: 'Meta reports {v} of spend per sale today',              es: 'Meta reporta {v} de pauta por venta hoy' },
  meta_cost_per_booking_today: { group: 'ads',      better: 'lower',  fmt: 'money2',
    en: '{v} of ad spend per booked call today',                 es: '{v} de pauta por llamada agendada hoy' },
  cpa_true_7d:                 { group: 'ads',      better: 'lower',  fmt: 'money',
    en: 'each closed deal cost {v} in ads over the last 7 days', es: 'cada venta cerrada costó {v} de pauta en los últimos 7 días' },
  ghl_new_contacts_today:      { group: 'pipeline', better: 'higher', fmt: 'count', minDelta: 3,
    en: '{v} new leads yesterday',                               es: '{v} leads nuevos ayer' },
  leads_total_7d:              { group: 'pipeline', better: 'higher', fmt: 'count',
    en: '{v} leads in the last 7 days',                          es: '{v} leads en los últimos 7 días' },
  iclosed_calls_booked_yest:   { group: 'pipeline', better: 'higher', fmt: 'count', minDelta: 2,
    en: '{v} sales calls booked yesterday',                      es: '{v} llamadas de venta agendadas ayer' },
  setter_calls_booked_yest:    { group: 'pipeline', better: 'higher', fmt: 'count', minDelta: 2,
    en: '{v} calls booked by setters yesterday',                 es: '{v} llamadas agendadas por setters ayer' },
  booking_rate_7d:             { group: 'pipeline', better: 'higher', fmt: 'pct',
    en: '{v} of leads booked a call this week',                  es: '{v} de los leads agendó llamada esta semana' },
  iclosed_calls_held_yest:     { group: 'calls',    better: 'higher', fmt: 'count', minDelta: 2,
    en: '{v} sales calls held yesterday',                        es: '{v} llamadas de venta realizadas ayer' },
  show_rate_7d:                { group: 'calls',    better: 'higher', fmt: 'pct',
    en: '{v} of booked calls showed up this week',               es: '{v} de las llamadas agendadas se presentó esta semana' },
  iclosed_sales_yest:          { group: 'sales',    better: 'higher', fmt: 'count', minDelta: 1.5,
    en: '{v} deals closed yesterday',                            es: '{v} ventas cerradas ayer' },
  close_rate_yesterday:        { group: 'sales',    better: 'higher', fmt: 'pct',
    en: "{v} of yesterday's calls closed",                       es: '{v} de las llamadas de ayer cerró' },
  revenue_won_7d:              { group: 'sales',    better: 'higher', fmt: 'money',
    en: '{v} won in the last 7 days',                            es: '{v} ganados en los últimos 7 días' },
  close_rate_7d:               { group: 'sales',    better: 'higher', fmt: 'pct',
    en: '{v} of held calls closed this week',                    es: '{v} de las llamadas realizadas cerró esta semana' },
  roas_meta_7d:                { group: 'sales',    better: 'higher', fmt: 'money2',
    en: 'ads returned {v} per $1 over the last 7 days',          es: 'la pauta devolvió {v} por cada $1 en los últimos 7 días' },
  phase0_to_phase1_conv_7d:    { group: 'speed',    better: 'higher', fmt: 'pct',
    en: '{v} of new clients moved from Phase 0 to Phase 1 this week', es: '{v} de los clientes nuevos pasó de Fase 0 a Fase 1 esta semana' },
  phase1_cycle_days_p50:       { group: 'speed',    better: 'lower',  fmt: 'days',
    en: 'Phase 1 is taking {v}',                                 es: 'Fase 1 está tomando {v}' },
  phase2_cycle_days_p50:       { group: 'speed',    better: 'lower',  fmt: 'days',
    en: 'Phase 2 is taking {v}',                                 es: 'Fase 2 está tomando {v}' },
  fulfillment_days_to_launch_avg: { group: 'speed', better: 'lower',  fmt: 'days',
    en: 'launches are taking {v} on average',                    es: 'los lanzamientos están tomando {v} en promedio' },
  day7_at_risk_count:          { group: 'risk',     better: 'lower',  fmt: 'count', minDelta: 2,
    en: '{v} clients at risk (day 7 or later)',                  es: '{v} clientes en riesgo (día 7 o más)' },
  fulfillment_pending_activations: { group: 'risk', better: 'lower',  fmt: 'count', minDelta: 2,
    en: '{v} clients activated over 7 days ago and not launched', es: '{v} clientes activados hace más de 7 días y sin lanzar' },
};

function fmtNumber(value, fmt, lang) {
  const v = Number(value);
  if (!Number.isFinite(v)) return String(value);
  const trim = (n, d) => String(+n.toFixed(d));
  if (fmt === 'money')  return `$${Math.round(v).toLocaleString('en-US')}`;
  if (fmt === 'money2') return `$${v.toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`;
  if (fmt === 'pct')    return `${Math.round(v * 100)}%`;
  if (fmt === 'days')   return `${trim(v, 1)} ${lang === 'es' ? 'días' : 'days'}`;
  return Math.abs(v) < 10 ? trim(v, 1) : String(Math.round(v));
}

// 'good' | 'bad'. An unknown metric reads as something to watch.
function toneOf(metric, dir) {
  const info = METRICS[metric];
  if (!info) return 'bad';
  return (info.better === 'higher') === (dir === 'up') ? 'good' : 'bad';
}

// Reads yesterday's stored row ("Label ↑ 17 (baseline 7.07 ± 4.27, +2.33σ on n=28)").
function parsePrev(text) {
  if (!text) return null;
  const dir = text.includes('↑') ? 'up' : text.includes('↓') ? 'down' : null;
  if (!dir) return null;
  const m = String(text).match(/([+-]?\d+(?:\.\d+)?)σ/);
  return { dir, z: m ? Math.abs(parseFloat(m[1])) : null };
}

// snap: detectAnomaly's result. prev: parsePrev of yesterday's row, or null.
// Returns 'new' | 'ongoing' | 'worse' | 'resolved' | null (nothing to record or say).
function classify(snap, prev, { openBar = OPEN_BAR, stayBar = STAY_BAR } = {}) {
  if (!snap || !Number.isFinite(snap.z)) return null;
  const absZ = Math.abs(snap.z);
  const dir  = snap.z > 0 ? 'up' : 'down';
  if (prev && prev.dir === dir && absZ >= stayBar) {
    const worse = toneOf(snap.metric, dir) === 'bad' && prev.z != null && absZ - prev.z >= WORSE_BY;
    return worse ? 'worse' : 'ongoing';
  }
  const minDelta = (METRICS[snap.metric] || {}).minDelta || 0;
  if (absZ >= openBar && Math.abs(snap.value - snap.mean) >= minDelta) return 'new';
  if (prev && toneOf(snap.metric, prev.dir) === 'bad') return 'resolved';
  return null;
}

function fragment(item, lang) {
  const info = METRICS[item.metric];
  const { value, mean } = item.snap;
  const normal = lang === 'es' ? 'lo normal es cerca de' : 'normal is about';
  if (!info) return `${item.label || item.metric}: ${fmtNumber(value, 'count', lang)} (${normal} ${fmtNumber(mean, 'count', lang)})`;
  return `${info[lang].replace('{v}', fmtNumber(value, info.fmt, lang))} (${normal} ${fmtNumber(mean, info.fmt, lang)})`;
}

function sectionLines(items, lang, { withCheck = false } = {}) {
  const byGroup = new Map();
  for (const it of items) {
    const g = (METRICS[it.metric] || {}).group || 'other';
    if (!byGroup.has(g)) byGroup.set(g, []);
    byGroup.get(g).push(it);
  }
  const lines = [];
  for (const g of GROUP_ORDER) {
    const list = byGroup.get(g);
    if (!list) continue;
    const meta  = GROUPS[g];
    const title = meta ? meta[lang] : (lang === 'es' ? 'Otros' : 'Other');
    const body  = list.map(it => fragment(it, lang)).join('; ');
    let line = `• *${title}:* ${body.charAt(0).toUpperCase()}${body.slice(1)}.`;
    if (withCheck && meta) line += ` ${lang === 'es' ? meta.checkEs : meta.checkEn}`;
    if (withCheck && list.some(it => it.status === 'worse')) line += lang === 'es' ? ' Va empeorando.' : ' Getting worse.';
    lines.push(line);
  }
  return lines;
}

// items: [{ metric, label, status, snap }]. Returns the message, or null when
// there is nothing new to say (only 'ongoing' episodes, or no items).
function buildPulse(items, { lang = 'en', now = new Date() } = {}) {
  const L = lang === 'es' ? 'es' : 'en';
  const dirOf = it => (it.snap.z > 0 ? 'up' : 'down');
  const fresh = (items || []).filter(it => it.status === 'new' || it.status === 'worse');
  const good     = fresh.filter(it => it.status === 'new' && toneOf(it.metric, dirOf(it)) === 'good');
  const watch    = fresh.filter(it => toneOf(it.metric, dirOf(it)) === 'bad');
  const resolved = (items || []).filter(it => it.status === 'resolved');
  if (!good.length && !watch.length && !resolved.length) return null;

  const date = now.toLocaleDateString(L === 'es' ? 'es-CR' : 'en-US',
    { timeZone: 'America/Costa_Rica', weekday: 'short', month: 'short', day: 'numeric' });
  const out = [`*${L === 'es' ? 'Pulso del negocio' : 'Business pulse'} · ${date}*`];
  const add = (title, lines) => { if (lines.length) out.push('', `*${title}*`, ...lines); };
  add(L === 'es' ? 'BUENAS NOTICIAS' : 'GOOD NEWS', sectionLines(good, L));
  add(L === 'es' ? 'PARA VIGILAR' : 'KEEP AN EYE ON', sectionLines(watch, L, { withCheck: true }));
  add(L === 'es' ? 'DE VUELTA A LO NORMAL' : 'BACK TO NORMAL', sectionLines(resolved, L));
  return out.join('\n');
}

// ── Episodes over a period (weekly recap, monthly block) ─────────────────────
// The stored rows are one per metric per day an episode was open. Read back as
// episodes (consecutive days, same metric, same direction) they answer "what
// moved, for how long", which a list of daily firings never did.

// row: { key: 'anomaly:<metric>:<YYYY-MM-DD>', value: 'Label ↑ 17 (baseline 7.07 ± 4.27, +2.33σ on n=28)' }
function parseStored(row) {
  const parts = String((row && row.key) || '').split(':');
  const prev  = parsePrev(row && row.value);
  if (parts.length < 3 || !prev || !/^\d{4}-\d{2}-\d{2}$/.test(parts[2])) return null;
  const v = String(row.value).match(/[↑↓]\s*(-?\d+(?:\.\d+)?)/);
  const m = String(row.value).match(/baseline\s+(-?\d+(?:\.\d+)?)/);
  return { metric: parts[1], date: parts[2], dir: prev.dir, z: prev.z || 0,
           value: v ? parseFloat(v[1]) : null, mean: m ? parseFloat(m[1]) : null };
}

const dayNumber = d => Math.round(Date.parse(`${d}T12:00:00Z`) / 86400000);

function episodesFromRows(rows) {
  const pts = (rows || []).map(parseStored).filter(Boolean).sort((a, b) =>
    a.metric.localeCompare(b.metric) || a.dir.localeCompare(b.dir) || a.date.localeCompare(b.date));
  const eps = [];
  let cur = null;
  for (const p of pts) {
    const joins = cur && cur.metric === p.metric && cur.dir === p.dir && dayNumber(p.date) - dayNumber(cur.end) === 1;
    if (!joins) {
      cur = { metric: p.metric, dir: p.dir, tone: toneOf(p.metric, p.dir), start: p.date, end: p.date, days: 0, peakZ: -1, value: null, mean: null };
      eps.push(cur);
    }
    cur.end = p.date;
    cur.days += 1;
    if (p.z > cur.peakZ) { cur.peakZ = p.z; cur.value = p.value; cur.mean = p.mean; }
  }
  return eps;
}

// Things to watch first, then the longest, then the strongest.
function rankEpisodes(eps, minZ = OPEN_BAR) {
  return eps.filter(e => e.peakZ >= minZ).sort((a, b) =>
    (a.tone === 'bad' ? 0 : 1) - (b.tone === 'bad' ? 0 : 1) || b.days - a.days || b.peakZ - a.peakZ);
}

function episodeLine(e) {
  const day = d => new Date(`${d}T12:00:00Z`).toLocaleDateString('en-US', { timeZone: 'UTC', month: 'short', day: 'numeric' });
  const group = GROUPS[(METRICS[e.metric] || {}).group];
  const body  = fragment({ metric: e.metric, label: e.metric, snap: { value: e.value, mean: e.mean } }, 'en');
  const when  = e.days > 1 ? `${day(e.start)} to ${day(e.end)} (${e.days} days)` : day(e.start);
  return `• ${e.tone === 'bad' ? 'Watch' : 'Good'} · ${group ? group.en : 'Other'}: ${body} · ${when}`;
}

// Weekly recap section body. [] when nothing left the normal range.
function recapLines(rows, { limit = 5 } = {}) {
  const ranked = rankEpisodes(episodesFromRows(rows));
  const lines = ranked.slice(0, limit).map(episodeLine);
  if (ranked.length > limit) lines.push(`(+${ranked.length - limit} smaller ones)`);
  return lines;
}

// First recap of the month: last month's episodes. [] when there were none.
function monthlyBlock(rows, { month, limit = 5 } = {}) {
  const ranked = rankEpisodes(episodesFromRows(rows));
  if (!ranked.length) return [];
  const bad = ranked.filter(e => e.tone === 'bad').length;
  const lines = [`\`WHAT MOVED LAST MONTH\` (${month}: ${ranked.length} episode${ranked.length === 1 ? '' : 's'}, ${bad} to watch, ${ranked.length - bad} good news; each shown at its peak)`];
  lines.push(...ranked.slice(0, limit).map(episodeLine));
  if (ranked.length > limit) lines.push(`(+${ranked.length - limit} shorter ones)`);
  return lines;
}

module.exports = {
  OPEN_BAR, STAY_BAR, WORSE_BY, GROUPS, METRICS,
  fmtNumber, toneOf, parsePrev, classify, buildPulse,
  parseStored, episodesFromRows, rankEpisodes, recapLines, monthlyBlock,
};
