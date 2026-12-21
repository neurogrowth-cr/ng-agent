// Loss reason from REVI (lib/lostReasonFill.js) + its wiring in index.js.
// Run: node test/lost-reason-fill.test.js
const assert = require('assert');
const fs = require('fs');
const path = require('path');
const lr = require('../lib/lostReasonFill');

const tests = [];
function t(name, fn) { tests.push([name, fn]); }

// A stand-in for a supabase client: every chained call returns the same
// thenable, which resolves to the rows registered for the table.
function fakeDb(tables, calls = []) {
  return {
    from(table) {
      const q = {
        select() { return q; }, in() { return q; }, gte() { return q; }, order() { return q; }, eq() { return q; }, not() { return q; }, ilike() { return q; },
        range(from) { return Promise.resolve(from === 0 ? tables[table] : { data: [], error: null }); },
        then(ok, bad) { calls.push(table); return Promise.resolve(tables[table]).then(ok, bad); },
      };
      return q;
    },
  };
}

const NOW = Date.parse('2026-12-20T18:00:00Z');
const outcome = (id, extra = {}) => ({ id: `o-${id}`, appointment_id: id, outcome: 'lost', lost_reason: null, created_at: '2026-12-15T15:00:00Z', ...extra });
const appt = (id, email = 'p@example.com') => ({ id, scheduled_start: '2026-12-14T15:00:00Z', booked_at: '2026-12-10T15:00:00Z', created_at: '2026-12-10T15:00:00Z', ghl_appointment_id: `g-${id}`, prospect: { email } });
const score = (extra = {}) => ({ fathom_recording_id: 'r1', call_date: '2026-12-14T15:05:00Z', coaching_json: { deal: { status: 'dead' } }, prospect_signals: { objection_type: 'Liquidez inmediata' }, ...extra });

function world({ outcomes, appts, scores, answer, markers = new Set() }) {
  const written = [];
  const saved = [];
  const deps = {
    portal: fakeDb({ revops_sales_outcomes: { data: outcomes, error: null }, revops_appointments: { data: appts, error: null } }),
    revi: fakeDb({ closer_call_scores: { data: scores, error: null }, call_ledger: { data: [], error: null } }),
    classify: async () => (typeof answer === 'function' ? answer() : answer),
    hasMarker: async (k) => markers.has(k),
    saveMarker: async (k, v) => { saved.push([k, v]); },
    write: async (w) => { written.push(w); return { ok: true, filled: true }; },
  };
  return { deps, written, saved };
}

t('only lost and disqualified rows with no reason need one', () => {
  assert.strictEqual(lr.needsReason({ outcome: 'lost', lost_reason: null }), true);
  assert.strictEqual(lr.needsReason({ outcome: 'Disqualified', lost_reason: '  ' }), true);
  assert.strictEqual(lr.needsReason({ outcome: 'lost', lost_reason: 'budget' }), false);
  for (const o of ['won', 'follow_up', 'no_show']) assert.strictEqual(lr.needsReason({ outcome: o, lost_reason: null }), false);
});

t('the reasons are the dash picklist, minus what a call cannot show', () => {
  const dash = ['budget', 'timing', 'chose_competitor', 'no_decision', 'not_qualified', 'priority_shift', 'no_response', 'ghosted', 'other'];
  for (const r of lr.LOST_REASONS) assert.ok(dash.includes(r), r);
  assert.ok(!lr.LOST_REASONS.includes('no_response') && !lr.LOST_REASONS.includes('ghosted'));
});

t('a valid answer parses, with or without code fences', () => {
  assert.deepStrictEqual(lr.parseAnswer('{"lost_reason":"budget","objection":"price","evidence":"No tiene el monto hoy"}'),
    { ok: true, lostReason: 'budget', objection: 'price', evidence: 'No tiene el monto hoy' });
  assert.strictEqual(lr.parseAnswer('```json\n{"lost_reason":"Timing","objection":"timing"}\n```').lostReason, 'timing');
});

t('unclear is a read with no reason; a reason outside the list is no read', () => {
  assert.deepStrictEqual(lr.parseAnswer('{"lost_reason":"unclear","objection":"none","evidence":null}'), { ok: true, lostReason: null, objection: null, evidence: null });
  assert.strictEqual(lr.parseAnswer('{"lost_reason":"liquidez"}').ok, false);
  assert.strictEqual(lr.parseAnswer('I think it was the budget').ok, false);
  assert.strictEqual(lr.parseAnswer('{"lost_reason":"budget","objection":"money"}').objection, null);
});

t('the prompt carries the objection and the deal, never scores or coaching', () => {
  const p = lr.buildPrompt({ outcome: 'lost', callDateISO: '2026-12-14T15:05:00Z', coaching: { deal: { status: 'dead' }, criteria: 'SECRET-CRITIQUE', overall_score: 41 }, signals: { objection_type: 'Liquidez inmediata' } });
  assert.ok(p.includes('Liquidez inmediata') && p.includes('"status":"dead"') && p.includes('marked LOST'));
  assert.ok(!p.includes('SECRET-CRITIQUE') && !p.includes('overall_score'));
  assert.ok(lr.buildPrompt({ outcome: 'disqualified', callDateISO: '2026-12-14', coaching: null, signals: {} }).includes('DISQUALIFIED'));
});

t('signals stored as a doubly encoded string still parse', () => {
  assert.deepStrictEqual(lr.parseSignals(JSON.stringify(JSON.stringify({ objection_type: 'x' }))), { objection_type: 'x' });
  assert.deepStrictEqual(lr.parseSignals('not json'), {});
});

t('the call picked is the newest one not after the outcome', () => {
  const at = Date.parse('2026-12-15T15:00:00Z');
  const picked = lr.pickCall([
    { fathom_recording_id: 'old', call_date: '2026-12-01T15:00:00Z' },
    { fathom_recording_id: 'new', call_date: '2026-12-14T15:00:00Z' },
    { fathom_recording_id: 'later', call_date: '2026-12-25T15:00:00Z' },
  ], at);
  assert.strictEqual(picked.fathom_recording_id, 'new');
  assert.strictEqual(lr.pickCall([], at), null);
});

t('a dry run reads and classifies but writes nothing and remembers nothing', async () => {
  const w = world({ outcomes: [outcome('a1')], appts: [appt('a1')], scores: [score()], answer: '{"lost_reason":"budget","objection":"price","evidence":"sin liquidez"}' });
  const { tally, items } = await lr.run(w.deps, { dryRun: true, now: NOW });
  assert.strictEqual(tally.filled, 1);
  assert.strictEqual(items[0].status, 'would_fill');
  assert.deepStrictEqual(w.written, []);
  assert.deepStrictEqual(w.saved, []);
});

t('a live run writes the reason once and remembers it', async () => {
  const w = world({ outcomes: [outcome('a1')], appts: [appt('a1')], scores: [score()], answer: '{"lost_reason":"no_decision","objection":"authority","evidence":"falta el socio"}' });
  const { tally } = await lr.run(w.deps, { dryRun: false, now: NOW });
  assert.deepStrictEqual(w.written, [{ appointmentId: 'a1', lostReason: 'no_decision', objection: 'authority' }]);
  assert.strictEqual(w.saved[0][0], 'lost-reason:a1');
  assert.strictEqual(w.saved[0][1].status, 'filled');
  assert.strictEqual(tally.filled, 1);
});

t('a settled outcome is not asked again', async () => {
  const w = world({ outcomes: [outcome('a1')], appts: [appt('a1')], scores: [score()], answer: () => { throw new Error('must not be called'); }, markers: new Set(['lost-reason:a1']) });
  const { tally } = await lr.run(w.deps, { dryRun: false, now: NOW });
  assert.strictEqual(tally.candidates, 0);
  assert.deepStrictEqual(w.written, []);
});

t('no REVI call leaves the row alone and unmarked, so a later run retries', async () => {
  const w = world({ outcomes: [outcome('a1')], appts: [appt('a1')], scores: [], answer: () => { throw new Error('must not be called'); } });
  const { tally } = await lr.run(w.deps, { dryRun: false, now: NOW });
  assert.strictEqual(tally.noCall, 1);
  assert.deepStrictEqual(w.saved, []);
});

t('unclear is remembered but never written', async () => {
  const w = world({ outcomes: [outcome('a1')], appts: [appt('a1')], scores: [score()], answer: '{"lost_reason":"unclear"}' });
  const { tally } = await lr.run(w.deps, { dryRun: false, now: NOW });
  assert.strictEqual(tally.unclear, 1);
  assert.deepStrictEqual(w.written, []);
  assert.strictEqual(w.saved[0][1].status, 'unclear');
});

t('a bad model answer or a failed write counts as failed and stays unmarked', async () => {
  const bad = world({ outcomes: [outcome('a1')], appts: [appt('a1')], scores: [score()], answer: 'nonsense' });
  assert.strictEqual((await lr.run(bad.deps, { dryRun: false, now: NOW })).tally.failed, 1);
  assert.deepStrictEqual(bad.saved, []);
  const w = world({ outcomes: [outcome('a1')], appts: [appt('a1')], scores: [score()], answer: '{"lost_reason":"budget"}' });
  w.deps.write = async () => ({ ok: false, message: 'writer down' });
  assert.strictEqual((await lr.run(w.deps, { dryRun: false, now: NOW })).tally.failed, 1);
  assert.deepStrictEqual(w.saved, []);
});

t('a row someone filled in the meantime is remembered as already filled', async () => {
  const w = world({ outcomes: [outcome('a1')], appts: [appt('a1')], scores: [score()], answer: '{"lost_reason":"budget"}' });
  w.deps.write = async () => ({ ok: true, filled: false });
  const { tally } = await lr.run(w.deps, { dryRun: false, now: NOW });
  assert.strictEqual(tally.alreadyFilled, 1);
  assert.strictEqual(w.saved[0][1].status, 'already_filled');
});

t('the cap leaves the rest for the next run', async () => {
  const w = world({ outcomes: [outcome('a1'), outcome('a2'), outcome('a3')], appts: [appt('a1'), appt('a2'), appt('a3')], scores: [score()], answer: '{"lost_reason":"budget"}' });
  const { tally } = await lr.run(w.deps, { dryRun: false, maxPerRun: 2, now: NOW });
  assert.strictEqual(tally.filled, 2);
  assert.strictEqual(tally.capped, 1);
});

t('a portal read error throws instead of reporting zero', async () => {
  const w = world({ outcomes: [], appts: [], scores: [], answer: '' });
  w.deps.portal = fakeDb({ revops_sales_outcomes: { data: null, error: { message: 'timeout' } } });
  await assert.rejects(lr.run(w.deps, { now: NOW }), /portal outcomes read failed: timeout/);
});

t('index.js wires the job: dry by default, the RPC, the cron and its liveness entry', () => {
  const src = fs.readFileSync(path.join(__dirname, '..', 'index.js'), 'utf8');
  assert.ok(src.includes("process.env.LOST_REASON_FILL_MODE !== 'live'"));
  assert.ok(src.includes('SELECT ng_fill_outcome_lost_reason($1::uuid, $2::text, $3::text) AS filled'));
  assert.ok(/cron\.schedule\('0 16 \* \* \*',\s+wrapCronJob\('runLostReasonFill'/.test(src));
  assert.ok(/runLostReasonFill:\s+'0 16 \* \* \*'/.test(src));
});

t('index.js has the boot run-once, claimed before it runs and called at boot', () => {
  const src = fs.readFileSync(path.join(__dirname, '..', 'index.js'), 'utf8');
  const body = src.slice(src.indexOf('async function runLostReasonFillOnceIfRequested()'));
  assert.ok(body.indexOf('claimRunOnce(') > 0 && body.indexOf('claimRunOnce(') < body.indexOf('await runLostReasonFill('));
  assert.ok(src.includes("runLostReasonFillOnceIfRequested().catch("));
});

(async () => {
  for (const [name, fn] of tests) { await fn(); console.log(`ok - ${name}`); }
  console.log(`\n${tests.length} tests passed`);
})().catch((e) => { console.error(e); process.exit(1); });
