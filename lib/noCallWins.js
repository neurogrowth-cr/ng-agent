// Sales closed without a scheduled call, credited to their closer. Pure.
//
// A won deal with no call lives on an `opp:<GHL opportunity id>` carrier row
// in revops_appointments with no scheduled_start, so the portal view
// closer_month_scorecard (which counts calls) leaves it out and
// closer_month_unattributed lists it. Since dash #775 (2026-12-17) the portal
// page /admin/closer-scorecard credits such a sale to the closer named on the
// carrier row: it counts in that closer's Won and closed revenue, never in
// calls, show rate or close rate. Only what names no closer stays
// unattributed. This file is the same split, so Max reports the page's
// numbers. Source of truth: dash src/lib/revops-no-call-wins.ts and the route
// src/app/api/revops/reports/closer-scorecard/route.ts. Change both together.

function normEmail(value) {
  return String(value == null ? '' : value).trim().toLowerCase();
}

// One-hop alias resolution, the same rule as the view and index.js
// canonicalCloserId. `aliases` is the plain object buildCloserAliasMap returns.
function canonical(aliases, value) {
  const id = normEmail(value);
  return (aliases && aliases[id]) || id;
}

function amount(value) {
  const n = Number(value == null ? 0 : value);
  return Number.isFinite(n) ? n : 0;
}

// unRow: the month's closer_month_unattributed row (with `details`), or null.
// Returns { byCloser: { [canonicalEmail]: { won, revenue } }, unattributed }
// where unattributed is { outcomes, won, revenue } recomputed from the details
// left over, or null when the month has no unattributed row.
function splitNoCallWins(unRow, aliases) {
  const byCloser = {};
  if (!unRow) return { byCloser, unattributed: null };

  let details = unRow.details;
  if (typeof details === 'string') {
    try { details = JSON.parse(details); } catch (_) { details = []; }
  }

  let outcomes = 0;
  let won = 0;
  let revenue = 0;
  for (const d of Array.isArray(details) ? details : []) {
    const isWon = normEmail(d && d.outcome) === 'won';
    const closer = normEmail(d && d.closer_id) ? canonical(aliases, d.closer_id) : '';
    if (isWon && closer) {
      const sum = byCloser[closer] || (byCloser[closer] = { won: 0, revenue: 0 });
      sum.won += 1;
      sum.revenue += amount(d.revenue);
      continue;
    }
    outcomes += 1;
    if (isWon) {
      won += 1;
      revenue += amount(d.revenue);
    }
  }
  return { byCloser, unattributed: { outcomes, won, revenue } };
}

// A scorecard row for a closer whose month has sales without a call and no calls.
function emptyScorecardRow(closerId, month) {
  return {
    closer_id: closerId, month,
    calls_assigned: 0, unique_prospects: 0, outcomes_logged: 0, pending: 0,
    showed: 0, no_shows: 0, rescheduled: 0, qualified_attended: 0,
    won: 0, lost: 0, follow_up: 0, nurture: 0, disqualified: 0,
    revenue: '0.00', proposed_value: '0.00',
    show_rate_pct: null, close_rate_on_shows_pct: null, cancelled_no_shows: 0,
  };
}

// Every scorecard row with won_without_call and revenue_without_call, plus an
// empty row for a credited closer the view has no row for. Rows keep their
// order; added rows go last (they have no calls).
function withNoCallWins(rows, byCloser, month) {
  const out = (rows || []).map(r => ({ ...r }));
  for (const closer of Object.keys(byCloser || {})) {
    if (!out.some(r => normEmail(r.closer_id) === closer)) out.push(emptyScorecardRow(closer, month));
  }
  return out.map(r => {
    const wins = (byCloser || {})[normEmail(r.closer_id)];
    return { ...r, won_without_call: wins ? wins.won : 0, revenue_without_call: wins ? wins.revenue : 0 };
  });
}

function usd(n) {
  return `$${amount(n).toLocaleString('en-US', { maximumFractionDigits: 2 })}`;
}

// The Won figure as the page shows it: "1 (+2 no call)".
function wonLabel(r) {
  const extra = Number(r.won_without_call) || 0;
  return extra > 0 ? `${r.won} (+${extra} no call)` : `${r.won}`;
}

// Closed revenue as the page shows it: calls plus sales without a call.
function revenueLabel(r) {
  const extra = amount(r.revenue_without_call);
  const total = amount(r.revenue) + extra;
  if (!(Number(r.won_without_call) > 0)) return usd(total);
  return `${usd(total)} closed (${usd(r.revenue)} from calls, ${usd(extra)} without a call)`;
}

// The explanation line under a closer with sales without a call, or ''.
function noCallNote(r) {
  const n = Number(r.won_without_call) || 0;
  if (n <= 0) return '';
  return `• Includes ${n} sale${n === 1 ? '' : 's'} closed without a scheduled call, worth ${usd(r.revenue_without_call)}: counted in Won and revenue, not in the show or close rate.`;
}

// The month's unattributed line, from what is left after the split, or ''.
function unattributedLine(unattributed, month) {
  if (!unattributed || !(Number(unattributed.outcomes) > 0)) return '';
  const u = unattributed;
  return `Unattributed outcomes in ${month} (no scheduled call and no closer named, so credited to nobody): ${u.outcomes} outcomes, ${u.won} won, ${usd(u.revenue)}.`;
}

module.exports = {
  splitNoCallWins,
  emptyScorecardRow,
  withNoCallWins,
  wonLabel,
  revenueLabel,
  noCallNote,
  unattributedLine,
};
