// Morning outcome list: the copy and the pure decisions behind it.
//
// Ron, 2026-12-14. Every unlogged call already got a card, a nightly English
// reminder and a 3-day escalation to Ron, and 24 calls still sat without an
// outcome. The nudges were reaching people and being ignored: one card per
// call buried under thread bumps, plus a nightly text list nobody could tap.
// Now there is one list a day at 9:00 CR (the hour outcomes actually get
// logged), one message per call so each call takes its own tap, in Spanish
// for the team, and yesterday's open cards are deleted so the DM only shows
// what is still open. Ron's list is his own calls, in English as his
// other Max messages are, with one line per other closer in place of the old
// nightly escalation.
//
// No I/O here: index.js posts, deletes and stores. Tested by
// test/outcome-list.test.js.

'use strict';

// Cards per closer per morning: no cap (Ron, 2026-12-17). Every call without
// an outcome gets its card every day, so none is left behind a "plus N more"
// line. orderForList still takes a cap for a caller that wants one.
const LIST_CAP = Infinity;

const ES_WORD = {
  follow_up: 'Seguimiento',
  lost: 'Perdido',
  disqualified: 'No califica',
  no_show: 'No show',
  won: 'Ganado',
};

const LEGEND = {
  es: '📞 Seguimiento · 👎 Perdido · 🙅 No califica · 👻 No show',
  en: '📞 Open Deal · 👎 Lost · 🙅 No Fit · 👻 No show',
};

// Ron reads Max in English; the closers' lists are in Spanish.
function listLang(slackId, ronSlackId) {
  return slackId && slackId === ronSlackId ? 'en' : 'es';
}

// One line, no escaped newlines, capped. Same job as index.js truncateOneLine.
function flat(s, max) {
  const one = String(s || '')
    .replace(/\\r\\n|\\n|\\r/g, ' ')
    .replace(/\s*[\r\n]+\s*/g, ' ')
    .replace(/\s{2,}/g, ' ')
    .trim();
  return one.length > max ? `${one.slice(0, max - 1).trimEnd()}…` : one;
}

// The Spanish name of an action. On the VSL pipeline Lost and No Fit are one
// stage, so its single button reads as both.
function actWordEs(act) {
  if (act.outcome === 'lost' && /no ?fit/i.test(String(act.label || ''))) return 'Perdido / No califica';
  return ES_WORD[act.outcome] || act.outcome;
}

function wordForOutcomeEs(outcome, acts) {
  const act = (acts || []).find(a => a.outcome === outcome);
  return act ? actWordEs(act) : (ES_WORD[outcome] || outcome);
}

// "20 nov, 5:00 p. m." in Costa Rica time.
function whenEs(iso) {
  if (!iso) return '';
  return new Date(iso).toLocaleString('es-CR', {
    timeZone: 'America/Costa_Rica', day: 'numeric', month: 'short', hour: 'numeric', minute: '2-digit',
  });
}

// "Nov 20" in Costa Rica time.
function dayEn(iso) {
  if (!iso) return '';
  return new Date(iso).toLocaleString('en-US', { timeZone: 'America/Costa_Rica', month: 'short', day: 'numeric' });
}

function heldAgoEs(heldDays) {
  if (!(heldDays > 0)) return 'hoy';
  return heldDays === 1 ? 'hace 1 día' : `hace ${heldDays} días`;
}

// Oldest call first, so the longest-waiting answer is the first one read.
// Returns the entries that get a card and how many did not fit.
function orderForList(entries, cap = LIST_CAP) {
  const sorted = [...(entries || [])].sort((a, b) =>
    String(a.appt?.scheduled_start || '').localeCompare(String(b.appt?.scheduled_start || '')));
  const limit = Number.isFinite(cap) && cap > 0 ? cap : sorted.length;
  return { shown: sorted.slice(0, limit), overflow: Math.max(0, sorted.length - limit) };
}

// One row per other closer with calls 3+ days unlogged, for Ron's header.
// `escalations` is [{ closerName, scheduledStart }]; Ron's own calls are left
// out by the caller because they sit in his list as cards.
function othersSummary(escalations) {
  const byName = new Map();
  for (const e of escalations || []) {
    const name = e.closerName || 'Unknown';
    const row = byName.get(name) || { name, count: 0, oldest: null };
    row.count += 1;
    if (e.scheduledStart && (!row.oldest || e.scheduledStart < row.oldest)) row.oldest = e.scheduledStart;
    byName.set(name, row);
  }
  return [...byName.values()].sort((a, b) => b.count - a.count || a.name.localeCompare(b.name));
}

// The first message of the morning list. Null when there is nothing to say.
function buildListHeader({ lang, count, overflow = 0, others = [] }) {
  const lines = [];
  if (lang === 'es') {
    if (!count) return null;
    lines.push(`📋 *Llamadas sin resultado: ${count}*`);
    lines.push(`Toca una reacción en cada llamada de abajo: ${LEGEND.es}. Si se cerró, responde en esa llamada \`ganado 5000\` con el monto real.`);
    if (overflow) lines.push(`Y ${overflow} más antiguas que no caben aquí: dímelas por aquí o muévelas en GHL.`);
    return lines.join('\n');
  }
  if (!count && !others.length) return null;
  if (count) {
    lines.push(`📋 *Your calls without an outcome: ${count}*`);
    lines.push(`Tap one reaction on each call below: ${LEGEND.en}. If it closed, reply on that call \`won 5000\` with the real amount.`);
    if (overflow) lines.push(`Plus ${overflow} older ones that do not fit here: tell me here or move them in GHL.`);
  } else {
    lines.push('📋 *Calls without an outcome*');
  }
  if (others.length) {
    if (count) lines.push('');
    lines.push('Other closers, 3+ days without an outcome (they get their own list at 9 AM):');
    for (const o of others) {
      lines.push(`• ${o.name}: ${o.count} ${o.count === 1 ? 'call' : 'calls'}${o.oldest ? `, oldest ${dayEn(o.oldest)}` : ''}`);
    }
  }
  return lines.join('\n');
}

// One call, in Spanish. Same parts and order as the English card
// (buildOutcomeCardText in index.js), so both closers read the same evidence.
function buildListCardEs({ prospectName, whenStr, heldDays, rec, proposal = {}, funnel, acts = [], reopened }) {
  const lines = [`📋 *${prospectName}*, ${whenStr}, ${heldAgoEs(heldDays)}`];
  if (reopened) {
    lines.push(`♻️ Ya la habías registrado${reopened.date ? ` el ${reopened.date}` : ''}, pero el portal la borró cuando la cita cambió de hora en GHL. Dime qué pasó en esta llamada.`);
  }

  if (rec) {
    const parts = [rec.durationMin ? `${rec.durationMin} min` : null, rec.score != null ? `nota ${rec.score}/100` : null].filter(Boolean);
    lines.push(`🎙️ REVI la grabó${parts.length ? ` (${parts.join(', ')})` : ''}, así que quedó como asistió${rec.url ? ` <${rec.url}|↗>` : ''}`);
  } else {
    lines.push('❔ REVI no tiene grabación de esta llamada.');
  }

  const sig = rec?.signals || {};
  const evidence = [rec?.dealRecovery, sig.objection_type, sig.stated_timeline]
    .map(s => String(s || '').trim()).filter(Boolean)[0];
  if (evidence) lines.push(`🧠 ${flat(evidence, 340)}`);
  const sigBits = [
    sig.buying_signal_strength && `señal de compra: ${sig.buying_signal_strength}`,
    rec?.icpFit && `ICP: ${flat(rec.icpFit, 90)}`,
  ].filter(Boolean);
  if (sigBits.length) lines.push(`🔎 ${sigBits.join(' · ')}`);

  if (funnel?.to_stage_name) {
    lines.push(`📊 GHL: ${funnel.to_stage_name}${funnel.detected_on ? ` desde ${funnel.detected_on}` : ''}`);
  }

  const tapList = xs => xs.map(a => `${a.emoji} *${actWordEs(a)}*`).join(' · ');
  lines.push('');
  if (proposal.wonHint) {
    const amt = proposal.revenueHint ? ` (REVI escuchó $${proposal.revenueHint})` : '';
    lines.push(`🎉 Sonó a cierre${amt}. Nunca registro *Ganado* por mi cuenta.`);
    lines.push(`→ Responde \`ganado <monto>\` cuando el dinero sea real · o toca ${tapList(acts)} si terminó distinto.`);
  } else if (proposal.outcome && proposal.confidence === 'high') {
    const others = acts.filter(a => a.outcome !== proposal.outcome);
    lines.push(`→ ✅ confirma *${wordForOutcomeEs(proposal.outcome, acts)}* · ❌ descarta · \`ganado <monto>\` · o toca ${tapList(others)}`);
  } else if (proposal.outcome) {
    const own = acts.find(a => a.outcome === proposal.outcome);
    const others = acts.filter(a => a.outcome !== proposal.outcome);
    lines.push(`→ Parece *${wordForOutcomeEs(proposal.outcome, acts)}*: toca ${own ? own.emoji : `\`${(ES_WORD[proposal.outcome] || proposal.outcome).toLowerCase()}\``} para confirmar.`);
    lines.push(`   O ${tapList(others)} · \`ganado <monto>\`.`);
  } else {
    lines.push(`→ No lo puedo saber desde aquí: toca ${tapList(acts)} · o responde \`ganado <monto>\`.`);
  }
  return lines.join('\n');
}

// What Max answers in the card's thread once a Spanish card is logged.
function loggedLineEs({ word, prospectName, revenue, move }) {
  const head = `Listo: *${word}*${revenue ? ` ($${revenue})` : ''} para ${prospectName}.`;
  if (!move) return head;
  if (move.ok) {
    return move.already
      ? `${head} La tarjeta de GHL ya estaba en *${move.label}*.`
      : `${head} Moví la tarjeta de GHL a *${move.label}*.`;
  }
  return `${head} ⚠️ Quedó en el portal, pero no pude mover la tarjeta de GHL (${move.message || 'error desconocido'}). Muévela a mano.`;
}

function alreadyLoggedEs(existingOutcome) {
  return `Ya estaba registrada como *${ES_WORD[existingOutcome] || existingOutcome || 'desconocido'}*. Nunca la cambio, así que no hice nada.`;
}

const WON_NEEDS_AMOUNT_ES = 'Casi: para registrar *Ganado* necesito el monto real, por ejemplo `ganado 3500`.';

module.exports = {
  LIST_CAP,
  ES_WORD,
  listLang,
  actWordEs,
  whenEs,
  heldAgoEs,
  orderForList,
  othersSummary,
  buildListHeader,
  buildListCardEs,
  loggedLineEs,
  alreadyLoggedEs,
  WON_NEEDS_AMOUNT_ES,
};
