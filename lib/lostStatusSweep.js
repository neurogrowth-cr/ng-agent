'use strict';
// Weekly sweep of the Lost and No Fit columns (Ron, 2026-12-31).
//
// A card a person drags to Lost or No Fit keeps status `open`, because dragging
// only changes the column. 2,414 of them had piled up by 2026-12-30. This picks
// the open cards left in those two columns so the caller can close them as
// ABANDONED. Never status `lost`: that fires "Outcome: Generic Lost" and the
// Outcome Webhook. Abandoned fires nothing (tested 2026-12-30).
//
// Pure: no network, no clock of its own. The caller reads GHL and writes.

const CONFIG = {
  stages: {
    lost: '8eff3fbb-3cc0-474f-bbe7-df4704e0a668',
    noFit: '49cd4227-204c-4052-af94-78b961e96fab',
  },
  // A lead who held a call stays open, so the outcome loop still asks the closer.
  heldCallTag: 'call-showed',
  // A card moved in the last 48 hours is left for the next run: the tags of a
  // call held today may not be on the contact yet.
  graceMs: 48 * 60 * 60 * 1000,
  // More than this in one week is not hand drags, it is something else moving
  // cards. The run closes nothing and says so.
  maxPerRun: 300,
};
const STAGE_IDS = new Set(Object.values(CONFIG.stages));

function hasHeldCall(tags) {
  return (Array.isArray(tags) ? tags : []).some((t) => String(t).toLowerCase() === CONFIG.heldCallTag);
}

// cards: GHL opportunities read from the Lost and No Fit columns with status open.
// Returns { abandon, held, recent, foreign }. A card outside the two columns or
// not open is `foreign` and never touched, whatever the search returned.
function selectSweep(cards, { now = Date.now() } = {}) {
  const out = { abandon: [], held: [], recent: [], foreign: [] };
  const seen = new Set();
  for (const o of Array.isArray(cards) ? cards : []) {
    if (!o || !o.id || seen.has(o.id)) continue;
    seen.add(o.id);
    const open = String(o.status || '').toLowerCase() === 'open';
    if (!open || !STAGE_IDS.has(o.pipelineStageId)) { out.foreign.push(o); continue; }
    if (hasHeldCall(o.contact?.tags)) { out.held.push(o); continue; }
    const moved = Date.parse(o.lastStageChangeAt || o.updatedAt || '');
    if (!Number.isFinite(moved) || now - moved < CONFIG.graceMs) { out.recent.push(o); continue; }
    out.abandon.push(o);
  }
  return out;
}

// What the columns must look like after a live run: the only open cards left are
// the ones the run set aside on purpose or failed to close.
function expectedOpenAfter({ held = 0, recent = 0, failed = 0, foreign = 0 } = {}) {
  return held + recent + failed + foreign;
}

// level: green | red. Red means Ron reads the line.
function evaluate({ mode, picked = 0, closed = 0, failed = 0, overCap = false, foreign = 0, openAfter = null, expectedAfter = null, recheckFailed = false } = {}) {
  const reasons = [];
  if (overCap) reasons.push(`${picked} tarjetas abiertas, más del tope de ${CONFIG.maxPerRun}: no cerré ninguna`);
  if (failed > 0) reasons.push(`${failed} no se pudieron cerrar`);
  if (foreign > 0) reasons.push(`${foreign} tarjetas fuera de Lost o No Fit en la búsqueda: no las toqué`);
  if (mode === 'live' && !overCap && openAfter !== null && expectedAfter !== null && openAfter > expectedAfter) {
    reasons.push(`quedan ${openAfter} abiertas y esperaba ${expectedAfter}`);
  }
  if (recheckFailed) reasons.push('no pude volver a leer GHL para confirmar el resultado');
  return { level: reasons.length ? 'red' : 'green', reasons };
}

function verdictLine({ mode, picked = 0, closed = 0, held = 0, recent = 0, health } = {}) {
  const dry = mode === 'dry_run';
  const did = dry ? `se cerrarían ${picked}` : `cerradas como abandonadas ${closed}`;
  const kept = ` Siguen abiertas: ${held} con llamada realizada, ${recent} movidas hace menos de 48 h.`;
  if (health && health.level !== 'green') return `⚠️ ISSUES · Limpieza Lost y No Fit (${mode}): ${health.reasons.join('; ')}. ${did[0].toUpperCase()}${did.slice(1)}.${kept}`;
  return `✅ ALL GREEN · Limpieza Lost y No Fit (${mode}): ${did}.${kept}`;
}

module.exports = { CONFIG, STAGE_IDS, hasHeldCall, selectSweep, expectedOpenAfter, evaluate, verdictLine };
