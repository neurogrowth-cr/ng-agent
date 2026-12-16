// ng-sentinel WhatsApp listener health: pure logic (classification, streaks, text).
// index.js owns the wa.heartbeat read and the DM to Ron.
// Recipe: ~/automations/ops/recipes/wa-unanswered-daily.md §"Watched by".
//
// ng-sentinel (Railway) upserts wa.heartbeat (id=1) every 60 s with its state.
// Two failure kinds, the AXON shape (lib/axonHealth.js), never mixed:
//   down  = the read worked and the beat is older than 15 min, or the
//           listener says it is not 'ready' (logged out, waiting for a code).
//   blind = the read failed: Max cannot see the listener; it may be fine.
// Each kind needs 3 polls in a row (10-min cadence) before Ron hears, repeats
// every 6 h while it lasts, and posts one recovery line.

const { errorOneLine } = require('./axonHealth');

const WA_HEARTBEAT_STALE_MS = 15 * 60 * 1000;
const WA_WATCH_STREAK = 3;
const WA_WATCH_REALERT_MS = 6 * 60 * 60 * 1000;

function classifyWaHeartbeat({ data, error, thrown, now = Date.now() } = {}) {
  if (thrown) return { kind: 'blind', reason: `heartbeat check threw: ${errorOneLine(thrown)}` };
  if (error) return { kind: 'blind', reason: `heartbeat read failed: ${errorOneLine(error)}` };
  const row = Array.isArray(data) ? data[0] : data;
  if (!row || !row.at) return { kind: 'down', reason: 'no heartbeat row, the listener has never reported' };
  const age = now - new Date(row.at).getTime();
  if (!(age < WA_HEARTBEAT_STALE_MS)) return { kind: 'down', reason: `last beat ${Math.round(age / 60000)} min ago (cadence is 1 min)` };
  if (row.state !== 'ready') return { kind: 'down', reason: `listener state is '${String(row.state || 'unknown')}', not 'ready' (WhatsApp may be logged out or waiting for a link code)` };
  return { kind: 'ok', reason: null };
}

function newWaWatchState() {
  return { down: { streak: 0, alerted: false, lastAlertAt: 0 }, blind: { streak: 0, alerted: false, lastAlertAt: 0 } };
}

const downText = (reason) => `🔴 *WhatsApp listener (ng-sentinel) is not listening*: ${reason}.\n` +
  'Client group messages are not being stored, so the unanswered list and the weekly client voice will be incomplete. ' +
  'Check the ng-sentinel service on Railway (project confident-analysis) logs; if it asks for a link code, relink your phone. ' +
  'This repeats every 6 h until it recovers.';
const blindText = (reason) => `🟠 *Max cannot read the WhatsApp listener heartbeat*: ${reason}.\n` +
  'This is a database or key problem, not proof the listener is down. Check that WA_SUPABASE_KEY on Max is set and Supabase is answering. ' +
  'This repeats every 6 h until the read works.';
const DOWN_RECOVERY = '✅ *WhatsApp listener is back*: heartbeat fresh and ready.';
const BLIND_RECOVERY = '✅ *Max can read the WhatsApp listener heartbeat again.*';

function stepWaWatch(prev, result, now = Date.now()) {
  const state = { down: { ...prev.down }, blind: { ...prev.blind } };
  const posts = [];
  const fire = (k, text) => {
    const s = state[k];
    s.streak += 1;
    if (s.streak < WA_WATCH_STREAK) return;
    if (s.alerted && now - s.lastAlertAt < WA_WATCH_REALERT_MS) return;
    s.alerted = true; s.lastAlertAt = now; posts.push(text);
  };
  const clear = (k, text) => {
    const s = state[k];
    s.streak = 0;
    if (s.alerted) { s.alerted = false; s.lastAlertAt = 0; posts.push(text); }
  };
  if (result.kind === 'blind') { fire('blind', blindText(result.reason)); return { state, posts }; }
  clear('blind', BLIND_RECOVERY);
  if (result.kind === 'down') fire('down', downText(result.reason));
  else clear('down', DOWN_RECOVERY);
  return { state, posts };
}

module.exports = { WA_HEARTBEAT_STALE_MS, WA_WATCH_STREAK, WA_WATCH_REALERT_MS, classifyWaHeartbeat, newWaWatchState, stepWaWatch };
