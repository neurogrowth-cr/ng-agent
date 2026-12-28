'use strict';
// Agent work orders, Max's side (plan of record UPDATE 2026-12-26, proposal
// 11.5; build step 2 of the campaign loop). An agent may hand work to another
// agent only as a typed order that Max writes, keeps and closes in plain code,
// with no model call. Pure: no Slack, no DB. index.js does the I/O.
//
// Step 2 is the shadow recorder and nothing more: from the verdict events AXON
// reports (ng-axon lib/agent-events.js campaignVerdictEvent, kind job_done,
// payload.type campaign_verdict) Max writes the draft_fix order he WOULD have
// created into public.agent_work_orders (migration 029). Nothing reads those
// rows, nothing is sent, no agent acts on one.
//
// An order carries ids and counts. Never a draft, a transcript or words written
// by a prospect or a client: the agent that takes an order reads the source
// itself, as data. A new order type needs a ruling in the plan of record.

const TYPES = ['draft_fix', 'review_draft', 'reread'];
const STATES = ['open', 'done', 'failed', 'expired'];
const MODES = ['off', 'shadow', 'live'];
const AGENTS = ['max', 'revi', 'axon', 'kai'];
const SUBJECT_MAX_BYTES = 4096;
const VERDICT_EVENT_TYPE = 'campaign_verdict';
// How far back the recorder looks for verdict events with no order yet.
const VERDICT_LOOKBACK_DAYS = 30;
// The fix a verdict points to, in the Outbound Campaign Brain's order (plan of
// record UPDATE 2026-12-10): a weak gate 1 is the list and the profile, a weak
// gate 2 the first message, few positives at gate 3 a tighter list.
const FIX_BY_GATE = { 1: 'list_brief', 2: 'first_message', 3: 'tighter_list' };
const STATE_BY_GATE = { 1: ['debil'], 2: ['debil'], 3: ['pocos_positivos'] };

// Shadow unless told otherwise: the recorder only writes its own table.
// live is not built, so it reads as shadow: a mistyped variable can never
// make an order real.
function ordersMode(env = process.env) {
  const m = String(env.WORK_ORDERS_MODE || 'shadow').toLowerCase();
  if (m === 'off') return 'off';
  return 'shadow';
}

// A verdict event that calls for a fix, as AXON reports it. Anything else,
// including a verdict event with a state its gate cannot have, is not one.
function verdictOf(evt) {
  if (!evt || evt.source !== 'axon' || evt.kind !== 'job_done') return null;
  const p = evt.payload && typeof evt.payload === 'object' && !Array.isArray(evt.payload) ? evt.payload : null;
  if (!p || p.type !== VERDICT_EVENT_TYPE) return null;
  const gate = Number(p.gate);
  const campaignId = p.campaign_id == null ? '' : String(p.campaign_id).trim();
  if (!campaignId || !STATE_BY_GATE[gate] || !STATE_BY_GATE[gate].includes(p.state)) return null;
  const cohort = Number(p.cohort) > 1 ? Math.floor(Number(p.cohort)) : 1;
  return {
    campaignId, customerId: p.customer_id == null ? null : String(p.customer_id), gate, cohort, state: p.state,
    n: Number.isFinite(Number(p.n)) && p.n != null ? Number(p.n) : null,
    k: Number.isFinite(Number(p.k)) && p.k != null ? Number(p.k) : null,
    at: typeof p.at === 'string' ? p.at : null,
  };
}

const orderKey = (type, v) => `${type}:${v.campaignId}:g${v.gate}:c${v.cohort}`;

// The draft_fix order for one verdict event, or null. The subject is built
// field by field from validated values: no text from the event is copied in,
// so nothing a model or a person wrote can ride along.
function draftFixOrder(evt, { mode = 'shadow' } = {}) {
  const v = verdictOf(evt);
  if (!v) return null;
  return {
    type: 'draft_fix', from_agent: 'axon', to_agent: 'axon',
    subject_key: `campaign_verdict:${v.campaignId}:g${v.gate}`,
    subject: { campaign_id: v.campaignId, customer_id: v.customerId, gate: v.gate, cohort: v.cohort, state: v.state, n: v.n, k: v.k, verdict_at: v.at, fix: FIX_BY_GATE[v.gate], worker: 'document_factory' },
    source_event_id: Number.isFinite(Number(evt.id)) ? Number(evt.id) : null,
    owner: null, due_at: null, spend_cap_usd: null,
    state: 'open', mode,
    idempotency_key: orderKey('draft_fix', v),
  };
}

// What is wrong with a row before it is written. Empty means it may be stored.
function orderProblems(row) {
  const out = [];
  if (!row || typeof row !== 'object') return ['not an order'];
  if (!TYPES.includes(row.type)) out.push(`unknown type ${row.type}`);
  if (!AGENTS.includes(row.from_agent)) out.push(`unknown from_agent ${row.from_agent}`);
  if (!AGENTS.includes(row.to_agent)) out.push(`unknown to_agent ${row.to_agent}`);
  if (!STATES.includes(row.state)) out.push(`unknown state ${row.state}`);
  if (!['shadow', 'live'].includes(row.mode)) out.push(`unknown mode ${row.mode}`);
  if (!row.subject_key) out.push('subject_key is required');
  const key = String(row.idempotency_key || '');
  if (!key || key.length > 200) out.push('idempotency_key is required (1-200 chars)');
  const subject = row.subject && typeof row.subject === 'object' && !Array.isArray(row.subject) ? row.subject : null;
  if (!subject) out.push('subject must be an object');
  else if (Buffer.byteLength(JSON.stringify(subject), 'utf8') > SUBJECT_MAX_BYTES) out.push(`subject over ${SUBJECT_MAX_BYTES} bytes`);
  return out;
}

// The orders to write for a batch of events. existingKeys: idempotency keys
// already in the table. One order per verdict, however many times its event
// shows up; a malformed row is counted, never written.
function planOrders(events = [], { existingKeys = new Set(), mode = 'shadow' } = {}) {
  const seen = new Set(existingKeys);
  const rows = [];
  let verdicts = 0, known = 0, bad = 0;
  for (const evt of events) {
    const row = draftFixOrder(evt, { mode });
    if (!row) continue;
    verdicts++;
    if (seen.has(row.idempotency_key)) { known++; continue; }
    if (orderProblems(row).length) { bad++; continue; }
    seen.add(row.idempotency_key);
    rows.push(row);
  }
  return { rows, verdicts, known, bad };
}

// One log line per run that wrote something.
function runLine({ rows = [], verdicts = 0, known = 0, bad = 0 } = {}, mode = 'shadow') {
  const byFix = {};
  for (const r of rows) byFix[r.subject.fix] = (byFix[r.subject.fix] || 0) + 1;
  const parts = Object.keys(byFix).sort().map(f => `${byFix[f]} ${f}`);
  return `${mode}: ${rows.length} order(s) recorded${parts.length ? ` (${parts.join(', ')})` : ''} from ${verdicts} verdict event(s), ${known} already on record${bad ? `, ${bad} malformed` : ''}; nothing sent`;
}

module.exports = {
  TYPES, STATES, MODES, AGENTS, SUBJECT_MAX_BYTES, VERDICT_EVENT_TYPE, VERDICT_LOOKBACK_DAYS, FIX_BY_GATE,
  ordersMode, verdictOf, orderKey, draftFixOrder, orderProblems, planOrders, runLine,
};
