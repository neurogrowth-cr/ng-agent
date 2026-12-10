// A closer's calls of one month, one row per call. Pure except for the SQL
// text, which index.js runs on the portal's read-only pool.
//
// Why a fixed tool and not free SQL: "list my calls one by one" is the
// question Max failed in silence (2026-10-03, 2026-11-07). He knew the count
// from closer_monthly_scorecard but not where the rows live, and spent every
// tool round guessing column names. The rules for which calls count are also
// too long to guess: they are the ones of the portal view
// closer_month_scorecard (cancelled, deleted in GHL, superseded by a later
// booking, non-flywheel iClosed calls, closer aliases).
//
// CLOSER_CALLS_SQL repeats that view's `flagged` and `base` steps and returns
// the rows instead of the totals, so the number of rows for a closer equals
// that closer's calls_assigned. If the view changes in the dash, change this
// with it. No amounts: the list is for every team member.

const CLOSER_CALLS_SQL = `
WITH non_flywheel AS (
  SELECT DISTINCT (CASE WHEN jsonb_typeof(d.payload) = 'array' THEN d.payload -> 0 ELSE d.payload END -> 'event') ->> 'callPreviewId' AS call_id
    FROM iclosed_webhook_deliveries d
   WHERE d.normalized_event_type = 'Call booked'
     AND ((CASE WHEN jsonb_typeof(d.payload) = 'array' THEN d.payload -> 0 ELSE d.payload END -> 'event') ->> 'callPreviewId') IS NOT NULL
     AND COALESCE((CASE WHEN jsonb_typeof(d.payload) = 'array' THEN d.payload -> 0 ELSE d.payload END -> 'event_type') ->> 'slug', '')
         <> ALL (ARRAY['linkedin-flywheel', 'linkedin-flywheel-vsl', 'linkedin-flywheel-doc', 'estrategia-linkedin-flywheel-selfserving-ron'])
), flagged AS (
  SELECT a.id, a.prospect_id, a.closer_id, a.scheduled_start, o.outcome, o.payment_status, o.next_action_date,
         COALESCE((a.qualification_snapshot ->> 'cancelled') = 'true' AND (a.qualification_snapshot ->> 'reason') = 'deleted_in_ghl', false) AS is_deleted,
         COALESCE((a.qualification_snapshot ->> 'cancelled') = 'true', false)
           OR COALESCE(((a.qualification_snapshot -> 'ghl') ->> 'cancelled') = 'true', false)
           OR COALESCE(((a.qualification_snapshot -> 'iclosed') ->> 'cancelled') = 'true', false) AS is_cancelled,
         EXISTS (SELECT 1 FROM revops_appointments b
                  WHERE b.prospect_id = a.prospect_id AND b.scheduled_start > a.scheduled_start
                    AND NOT COALESCE((b.qualification_snapshot ->> 'cancelled') = 'true' AND (b.qualification_snapshot ->> 'reason') = 'deleted_in_ghl', false)) AS is_superseded
    FROM revops_appointments a
    LEFT JOIN revops_sales_outcomes o ON o.appointment_id = a.id
   WHERE a.scheduled_start IS NOT NULL
     AND COALESCE(a.ghl_appointment_id, '') NOT LIKE 'opp:%'
     AND (a.iclosed_call_id IS NULL OR a.iclosed_call_id NOT IN (SELECT call_id FROM non_flywheel))
)
SELECT COALESCE(ca.canonical_email, NULLIF(lower(trim(f.closer_id)), ''), 'unassigned') AS closer_id,
       f.scheduled_start,
       p.full_name, lower(p.email) AS email, p.company,
       f.outcome, f.payment_status, f.next_action_date,
       (f.outcome IS NULL AND f.is_cancelled) AS cancelled_no_show
  FROM flagged f
  LEFT JOIN revops_closer_aliases ca ON ca.alias_email = lower(trim(f.closer_id))
  LEFT JOIN revops_prospects p ON p.id = f.prospect_id
 WHERE NOT (f.outcome IS NULL AND f.is_deleted)
   AND NOT ((f.outcome IS NULL OR f.outcome = 'rescheduled') AND f.is_superseded)
   AND to_char(date_trunc('month', f.scheduled_start AT TIME ZONE 'America/Costa_Rica'), 'YYYY-MM') = $1
 ORDER BY 1, f.scheduled_start`;

const MAX_ROWS = 150;

// How a call reads in the list: the same classes the scorecard counts.
function callResult(row) {
  if (!row.outcome) return row.cancelled_no_show ? 'no-show (cancelled)' : 'pending: no outcome logged';
  const map = {
    no_show: 'no-show', rescheduled: 'rescheduled', won: 'showed, won', lost: 'showed, lost',
    follow_up: 'showed, follow-up', nurture: 'showed, nurture', disqualified: 'showed, disqualified',
  };
  return map[row.outcome] || `pending (${row.outcome})`;
}

// "Sep 7, 10:00 AM" in Costa Rica time.
function crDateTime(value) {
  const d = new Date(value);
  if (Number.isNaN(d.getTime())) return 'no date';
  return d.toLocaleString('en-US', { timeZone: 'America/Costa_Rica', month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit' });
}

function matchCloser(rows, closerQuery) {
  const frag = String(closerQuery || '').trim().toLowerCase();
  return frag ? rows.filter(r => String(r.closer_id || '').includes(frag)) : rows;
}

// The tool's answer: one line per call, grouped by closer.
function formatCloserCalls(rows, month, closerQuery) {
  if (!rows.length) return `No calls in ${month}.`;
  const mine = matchCloser(rows, closerQuery);
  if (!mine.length) {
    const closers = [...new Set(rows.map(r => r.closer_id))].join(', ');
    return `No closer matching "${closerQuery}" in ${month}. Closers with calls: ${closers}`;
  }
  const byCloser = new Map();
  for (const r of mine) {
    if (!byCloser.has(r.closer_id)) byCloser.set(r.closer_id, []);
    byCloser.get(r.closer_id).push(r);
  }
  const lines = [`CALLS ${month} (same rules as closer_monthly_scorecard, so each closer's count equals calls_assigned; Costa Rica time; no amounts)`];
  let shown = 0;
  for (const [closer, calls] of byCloser) {
    lines.push('', `${closer}: ${calls.length} call${calls.length === 1 ? '' : 's'}`);
    calls.forEach((r, i) => {
      if (shown >= MAX_ROWS) return;
      shown += 1;
      const who = [r.full_name || '(no name)', r.company].filter(Boolean).join(', ');
      const extras = [
        r.email ? r.email : null,
        r.payment_status ? `payment: ${r.payment_status}` : null,
        r.next_action_date ? `next action: ${String(r.next_action_date).slice(0, 10)}` : null,
      ].filter(Boolean).join(' | ');
      lines.push(`${i + 1}. ${crDateTime(r.scheduled_start)} | ${who} | ${callResult(r)}${extras ? ` | ${extras}` : ''}`);
    });
  }
  if (mine.length > shown) lines.push('', `(${mine.length - shown} more not shown: name one closer to see all of theirs)`);
  return lines.join('\n');
}

module.exports = { CLOSER_CALLS_SQL, MAX_ROWS, callResult, crDateTime, matchCloser, formatCloserCalls };
