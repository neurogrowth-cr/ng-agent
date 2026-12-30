// Meta ad account billing watch. Recipe: ~/automations/ops/recipes/meta-account-billing-watch.md
//
// Meta stops every ad when a bill is not paid, and the campaigns keep saying
// ACTIVE. On 2026-12-23 it happened at 7:40 PM CR; the first alert was the lead
// volume watchdog 22 hours later, and only because form leads were missing.
// This reads the account's own status instead.
//
// Pure: no Slack, no DB, no network. index.js owns the I/O and the cron.
// Billing is Ron-only: these texts go to his DM, never to a channel, and the
// stored state holds no amounts.

const H = 60 * 60 * 1000;
const CR_OFFSET_MS = 6 * H; // Costa Rica is UTC-6, no DST

const STATE_KEY = 'meta-account-billing-state';
const REMIND_FROM_HOUR = 9;   // CR
const REMIND_MIN_GAP_H = 12;  // so an alert at 6 AM is not repeated at 9 AM
const FAILURES_BEFORE_ALARM = 3;

// Marketing API account_status. Anything not listed is treated as stopped:
// an unknown state must be looked at, not passed as fine.
const STATUS = {
  1:   { level: 'ok',      text: 'activa' },
  2:   { level: 'stopped', text: 'inhabilitada por Meta' },
  3:   { level: 'stopped', text: 'con un pago pendiente' },
  7:   { level: 'stopped', text: 'en revisión de riesgo' },
  8:   { level: 'stopped', text: 'con un cobro en proceso' },
  // Ads kept spending every day of the 2026-11-07 to 11-13 grace period, so
  // this one is the early warning.
  9:   { level: 'grace',   text: 'en periodo de gracia por un pago' },
  100: { level: 'stopped', text: 'por cerrarse' },
  101: { level: 'stopped', text: 'cerrada' },
};
const statusInfo = (code) => STATUS[code] || { level: 'stopped', text: `en un estado que no conozco (${code})` };

// Throws on anything that is not a real reading: "no answer" is never "active".
function parseReading(body) {
  if (body && body.error) throw new Error(`Meta: ${body.error.message || 'error without message'}`);
  if (!body || !Number.isInteger(body.account_status)) throw new Error('Meta answered without account_status');
  const cents = Number(body.balance);
  const usd = body.currency === 'USD' && body.balance != null && Number.isFinite(cents) && cents > 0 ? cents / 100 : null;
  return { status: body.account_status, balanceUsd: usd };
}

const crDay = (ms) => new Date(ms - CR_OFFSET_MS).toISOString().slice(0, 10);
const crHour = (ms) => new Date(ms - CR_OFFSET_MS).getUTCHours();

// prev: stored state or null. Returns { kind, state }; kind is null when there
// is nothing to say. since is null when the account was already like that on the
// first run, so the message never claims a start time Max did not see.
function decide(prev, reading, now) {
  const { level } = statusInfo(reading.status);
  const known = prev && Number.isInteger(prev.status);
  const changed = !known || prev.status !== reading.status;
  const state = {
    status: reading.status,
    since: changed ? (known ? now : null) : prev.since,
    notifiedAt: known ? prev.notifiedAt || null : null,
    failures: 0,
    brokenAt: null,
  };
  if (changed) {
    if (level !== 'ok') return { kind: level, state: { ...state, notifiedAt: now } };
    if (known && statusInfo(prev.status).level !== 'ok') {
      return { kind: 'recovered', state: { ...state, notifiedAt: null }, wasSince: prev.since };
    }
    return { kind: null, state };
  }
  const due = level === 'stopped'
    && (!state.notifiedAt || (crDay(now) > crDay(state.notifiedAt)
      && crHour(now) >= REMIND_FROM_HOUR
      && now - state.notifiedAt >= REMIND_MIN_GAP_H * H));
  return due ? { kind: 'reminder', state: { ...state, notifiedAt: now } } : { kind: null, state };
}

// A failed read keeps the last known status and says so after three in a row,
// at most once a day.
function decideFailure(prev, now) {
  const base = prev || { status: null, since: null, notifiedAt: null };
  const failures = (base.failures || 0) + 1;
  const quiet = base.brokenAt && now - base.brokenAt < 24 * H;
  const alarm = failures >= FAILURES_BEFORE_ALARM && !quiet;
  return { kind: alarm ? 'broken' : null, state: { ...base, failures, brokenAt: alarm ? now : base.brokenAt || null } };
}

function fmtCR(ms) {
  const d = new Date(ms - CR_OFFSET_MS);
  const mon = ['enero', 'febrero', 'marzo', 'abril', 'mayo', 'junio', 'julio', 'agosto', 'septiembre', 'octubre', 'noviembre', 'diciembre'][d.getUTCMonth()];
  const h = d.getUTCHours();
  return `${d.getUTCDate()} de ${mon}, ${h % 12 || 12}:${String(d.getUTCMinutes()).padStart(2, '0')} ${h >= 12 ? 'p. m.' : 'a. m.'}`;
}
function fmtSpan(ms) {
  const h = Math.max(1, Math.round(ms / H));
  if (h < 48) return h === 1 ? '1 hora' : `${h} horas`;
  return `${Math.round(h / 24)} días`;
}

function render(kind, { reading, state, wasSince, now, error }) {
  if (kind === 'broken') {
    return `⚠️ *CHECK BROKEN*: llevo ${state.failures} intentos seguidos sin poder leer el estado de la cuenta de Meta (${error}). No sé si los anuncios están activos.`;
  }
  if (kind === 'recovered') {
    const span = wasSince ? ` Estuvo así ${fmtSpan(now - wasSince)}.` : '';
    return `✅ *CUENTA DE META ACTIVA OTRA VEZ*.${span} Revisa hoy que los anuncios vuelvan a gastar.`;
  }
  const info = statusInfo(reading.status);
  const owed = reading.balanceUsd ? `Saldo que muestra Meta: $${reading.balanceUsd.toFixed(2)}.` : null;
  const act = 'Entra a la facturación de Meta (Billing & payments), paga el saldo y revisa el método de pago.';
  if (kind === 'grace') {
    return [`⚠️ *META: PAGO PENDIENTE, LOS ANUNCIOS SIGUEN CORRIENDO*. La cuenta está ${info.text}. Si no se paga, Meta los detiene.`, owed, act].filter(Boolean).join('\n');
  }
  const paymentish = [3, 8].includes(reading.status);
  const when = state.since ? `Lo vi el ${fmtCR(state.since)}.` : 'Ya estaba así cuando empecé a revisar.';
  const head = kind === 'reminder'
    ? `🔴 *ANUNCIOS DE META: SIGUEN DETENIDOS*. La cuenta está ${info.text}. ${when}`
    : `🔴 *ANUNCIOS DE META DETENIDOS*. La cuenta está ${info.text}. ${when}`;
  return [head, 'Las campañas siguen diciendo "activas", pero no salen anuncios.', owed,
    paymentish ? act : 'Entra a Meta Business y revisa el aviso de la cuenta.'].filter(Boolean).join('\n');
}

module.exports = { STATE_KEY, STATUS, FAILURES_BEFORE_ALARM, statusInfo, parseReading, decide, decideFailure, render, fmtCR, fmtSpan };
