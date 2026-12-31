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
        select() { return q; }, in() { return q; }, gte() { return q; }, lte() { return q; }, order() { return q; }, eq() { return q; }, not() { return q; }, ilike() { return q; },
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
    hasMarker: async (k) => (markers instanceof Map ? markers.get(k) || false : markers.has(k)),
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
  const dash = ['budget', 'timing', 'chose_competitor', 'no_decision', 'not_qualified', 'priority_shift', 'no_response', 'ghosted', 'no_show', 'canceled', 'other'];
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

t('a call in the slot is the same prospect by name, by a mistyped email, or by company domain', () => {
  const p = { full_name: 'Lic. Rolando Araya E.', email: 'ana.mora09@gmail.com' };
  assert.strictEqual(lr.sameProspect(p, { prospect_name: 'lic.rolando araya e.', prospect_email: 'other@yahoo.com' }), 'name');
  assert.strictEqual(lr.sameProspect(p, { prospect_name: 'Rolando Araya', prospect_email: null }), 'name');
  assert.strictEqual(lr.sameProspect(p, { prospect_name: 'ana.moras09@gmail.com', prospect_email: 'ana.moras09@gmail.com' }), 'email');
  assert.strictEqual(lr.sameProspect({ full_name: 'Dojo Costa Rica', email: 'ale@acme-group.com' }, { prospect_name: 'joaquin@acme-group.com', prospect_email: 'joaquin@acme-group.com' }), 'domain');
});

t('one shared word, a first name alone, or a shared free mail domain is not the same prospect', () => {
  assert.strictEqual(lr.sameProspect({ full_name: 'Nancy Jimenez', email: 'nancy@gmail.com' }, { prospect_name: 'Mario Jimenez', prospect_email: 'mario@gmail.com' }), null);
  assert.strictEqual(lr.sameProspect({ full_name: 'Sara', email: '' }, { prospect_name: 'Sara Mora', prospect_email: 'x@y.com' }), null);
  assert.strictEqual(lr.sameProspect({ full_name: 'Aldo Martinez', email: 'aldo@hotmail.com' }, { prospect_name: 'Allan Blanco', prospect_email: 'allan@hotmail.com' }), null);
  assert.strictEqual(lr.sameProspect({ full_name: '', email: '' }, { prospect_name: '', prospect_email: '' }), null);
  assert.strictEqual(lr.sameProspect(null, null), null);
});

t('two different recordings that qualify in one slot: none is used', () => {
  const a = { prospect: { full_name: 'Rolando Araya Mora', email: '' } };
  const one = { fathom_recording_id: 'r1', prospect_name: 'Rolando Araya' };
  const other = { fathom_recording_id: 'r2', prospect_name: 'Rolando Araya Mora' };
  assert.strictEqual(lr.pickSlotScores(a, [one, { fathom_recording_id: 'r9', prospect_name: 'Otra Persona' }]).length, 1);
  assert.deepStrictEqual(lr.pickSlotScores(a, [one, other]), []);
  assert.deepStrictEqual(lr.pickSlotScores(a, []), []);
});

t('with no email match, the call scored in the slot under the same name fills the reason', async () => {
  const a = appt('a1', ''); a.ghl_appointment_id = null; a.prospect.full_name = 'Rolando Araya Mora';
  const w = world({ outcomes: [outcome('a1')], appts: [a], scores: [score({ prospect_name: 'rolando araya', prospect_email: 'x@yahoo.com' }), score({ fathom_recording_id: 'r7', prospect_name: 'Otra Persona' })], answer: '{"lost_reason":"budget","objection_category":"price"}' });
  const { tally } = await lr.run(w.deps, { dryRun: false, now: NOW });
  assert.strictEqual(tally.filled, 1);
  assert.strictEqual(w.written[0].lostReason, 'budget');
});

t('with no email match and a stranger in the slot, it is still no call', async () => {
  const a = appt('a1', ''); a.ghl_appointment_id = null; a.prospect.full_name = 'Rolando Araya Mora';
  const w = world({ outcomes: [outcome('a1')], appts: [a], scores: [score({ prospect_name: 'Otra Persona', prospect_email: 'x@yahoo.com' })], answer: '{"lost_reason":"budget"}' });
  const { tally } = await lr.run(w.deps, { dryRun: false, now: NOW });
  assert.strictEqual(tally.noCall, 1);
  assert.strictEqual(w.written.length, 0);
});

t('a lost outcome on an appointment marked not attended is filled as no show, with no model call', async () => {
  const a = appt('a1'); a.attended = false;
  let asked = 0;
  const w = world({ outcomes: [outcome('a1', { outcome: 'disqualified' })], appts: [a], scores: [], answer: () => { asked += 1; return '{}'; } });
  const { tally, items } = await lr.run(w.deps, { dryRun: false, now: NOW });
  assert.deepStrictEqual(w.written, [{ appointmentId: 'a1', lostReason: 'no_show', objection: null }]);
  assert.strictEqual(asked, 0);
  assert.strictEqual(tally.filled, 1);
  assert.strictEqual(tally.noShow, 1);
  assert.strictEqual(items[0].status, 'filled');
  assert.strictEqual(w.saved[0][0], 'lost-reason:a1');
  assert.strictEqual(lr.pickAsks(items, { now: NOW, slackIdFor: () => 'U1' }).asks.length, 0);
});

t('a dry run writes nothing for a no show', async () => {
  const a = appt('a1'); a.attended = false;
  const w = world({ outcomes: [outcome('a1')], appts: [a], scores: [], answer: '' });
  const { tally, items } = await lr.run(w.deps, { dryRun: true, now: NOW });
  assert.strictEqual(w.written.length, 0);
  assert.strictEqual(w.saved.length, 0);
  assert.strictEqual(items[0].status, 'would_fill');
  assert.ok(lr.summaryLine(tally, true).includes('1 would be filled (1 as no show)'));
});

t('a recorded call beats the not-attended mark, and unknown attendance is not a no show', async () => {
  const a = appt('a1'); a.attended = false;
  const w = world({ outcomes: [outcome('a1')], appts: [a], scores: [score()], answer: '{"lost_reason":"budget"}' });
  await lr.run(w.deps, { dryRun: false, now: NOW });
  assert.strictEqual(w.written[0].lostReason, 'budget');
  for (const attended of [null, true, undefined]) {
    const b = appt('b1'); b.attended = attended;
    const w2 = world({ outcomes: [outcome('b1')], appts: [b], scores: [], answer: '' });
    const r = await lr.run(w2.deps, { dryRun: false, now: NOW });
    assert.strictEqual(r.tally.noCall, 1);
    assert.strictEqual(w2.written.length, 0);
  }
});

t('a failed no-show write is not marked, so the next run tries again', async () => {
  const a = appt('a1'); a.attended = false;
  const w = world({ outcomes: [outcome('a1')], appts: [a], scores: [], answer: '' });
  w.deps.write = async () => ({ ok: false, message: 'lost reason "no_show" is not allowed' });
  const { tally } = await lr.run(w.deps, { dryRun: false, now: NOW });
  assert.strictEqual(tally.failed, 1);
  assert.strictEqual(w.saved.length, 0);
});

t('the model is never offered no show or canceled; the closer is', () => {
  assert.ok(!lr.LOST_REASONS.includes('no_show') && !lr.LOST_REASONS.includes('canceled'));
  assert.strictEqual(lr.parseAnswer('{"lost_reason":"no_show"}').ok, false);
  assert.strictEqual(lr.askOptionForEmoji('door').reason, 'no_show');
  assert.strictEqual(lr.askOptionForEmoji('wastebasket').reason, 'canceled');
});

const H = 3600 * 1000;
const askItem = (id, extra = {}) => ({ appointmentId: id, outcome: 'lost', status: 'no_call', outcomeAt: new Date(NOW - 48 * H).toISOString(), closerId: 'closer@x.io', prospectName: 'Ana', callAt: '2026-12-17T16:00:00Z', ...extra });
const slackIdFor = (id) => (id === 'closer@x.io' ? 'U1' : null);

t('only no-call and unclear outcomes are asked about, once', () => {
  const items = [askItem('a1'), askItem('a2', { status: 'unclear' }), askItem('a3', { status: 'filled' }), askItem('a4', { status: 'failed' }), askItem('a5')];
  const { asks } = lr.pickAsks(items, { now: NOW, asked: new Set(['a5']), slackIdFor });
  assert.deepStrictEqual(asks.map((a) => a.appointmentId), ['a1', 'a2']);
  assert.strictEqual(asks[0].slackId, 'U1');
});

t('a no-call outcome waits a day for REVI; unclear does not; two weeks is too old', () => {
  const fresh = new Date(NOW - 2 * H).toISOString();
  const old = new Date(NOW - 15 * 86400000).toISOString();
  const { asks } = lr.pickAsks([
    askItem('fresh', { outcomeAt: fresh }),
    askItem('fresh-unclear', { outcomeAt: fresh, status: 'unclear' }),
    askItem('old', { outcomeAt: old }),
    askItem('no-date', { outcomeAt: null }),
  ], { now: NOW, slackIdFor });
  assert.deepStrictEqual(asks.map((a) => a.appointmentId), ['fresh-unclear']);
});

t('a closer with no Slack id is counted, not asked; no closer is skipped', () => {
  const { asks, unmapped } = lr.pickAsks([askItem('a1', { closerId: 'ghost@x.io' }), askItem('a2', { closerId: 'ghost@x.io' }), askItem('a3', { closerId: null })], { now: NOW, slackIdFor });
  assert.deepStrictEqual(asks, []);
  assert.deepStrictEqual(unmapped, { 'ghost@x.io': 2 });
});

t('at most five questions per closer per run', () => {
  const items = Array.from({ length: 8 }, (_, i) => askItem('a' + i));
  assert.strictEqual(lr.pickAsks(items, { now: NOW, slackIdFor }).asks.length, 5);
});

t('the question names the prospect, says why Max asks, and lists every option', () => {
  const es = lr.buildAskMessage({ prospectName: 'Ana Mora', callAt: '2026-12-17T16:00:00Z', outcome: 'lost', status: 'no_call', lang: 'es' });
  assert.ok(es.includes('¿Por qué se perdió *Ana Mora*') && es.includes('No hay llamada grabada'));
  assert.ok(/llamada del 17 dic/.test(es));
  for (const o of lr.ASK_OPTIONS) assert.ok(es.includes(o.char + ' ' + o.es), o.reason);
  const dq = lr.buildAskMessage({ prospectName: 'Ana', callAt: null, outcome: 'disqualified', status: 'unclear', lang: 'es' });
  assert.ok(dq.includes('se descalificó') && dq.includes('REVI analizó') && !dq.includes('llamada del'));
  const en = lr.buildAskMessage({ prospectName: '', callAt: null, outcome: 'lost', status: 'no_call', lang: 'en' });
  assert.ok(en.includes('Why was *this prospect* lost?'));
  assert.ok(!/[\u2014\u2013]/.test(es + dq + en));
});

t('every option is a reason the portal accepts, on an emoji no other route uses', () => {
  const portal = ['budget', 'timing', 'chose_competitor', 'no_decision', 'not_qualified', 'priority_shift', 'no_response', 'ghosted', 'no_show', 'canceled', 'other'];
  const taken = ['white_check_mark', 'x', 'no_entry', 'no_entry_sign', 'negative_squared_cross_mark', 'zzz', 'hourglass', 'hourglass_flowing_sand', 'page_facing_up', 'ghost', 'no_good', 'thumbsdown', 'telephone_receiver'];
  for (const o of lr.ASK_OPTIONS) {
    assert.ok(portal.includes(o.reason), o.reason);
    assert.ok(!taken.includes(o.emoji), o.emoji);
    assert.strictEqual(lr.askOptionForEmoji(o.emoji).reason, o.reason);
  }
  assert.strictEqual(new Set(lr.ASK_OPTIONS.map((o) => o.emoji)).size, lr.ASK_OPTIONS.length);
  assert.strictEqual(lr.askOptionForEmoji('white_check_mark'), null);
});

t('the saved line says what was stored, or that nothing changed', () => {
  const option = lr.askOptionForEmoji('money_with_wings');
  assert.strictEqual(lr.buildAskSavedLine({ option, filled: true, lang: 'es' }), 'Guardado: presupuesto o liquidez.');
  assert.strictEqual(lr.buildAskSavedLine({ option, filled: false, lang: 'es' }), 'Ese ya tenía motivo, no cambié nada.');
  assert.strictEqual(lr.buildAskSavedLine({ option, filled: true, lang: 'en' }), 'Saved: budget or cash flow.');
});

t('a run hands back what the question needs: closer, prospect, dates', async () => {
  const a = appt('a1'); a.closer_id = 'closer@x.io'; a.prospect.full_name = 'Ana Mora';
  const w = world({ outcomes: [outcome('a1')], appts: [a], scores: [], answer: '' });
  const { items } = await lr.run(w.deps, { dryRun: true, now: NOW });
  assert.deepStrictEqual(
    { closerId: items[0].closerId, prospectName: items[0].prospectName, outcomeAt: items[0].outcomeAt, callAt: items[0].callAt, status: items[0].status },
    { closerId: 'closer@x.io', prospectName: 'Ana Mora', outcomeAt: '2026-12-15T15:00:00Z', callAt: '2026-12-14T15:00:00Z', status: 'no_call' });
});

t('index.js asks dry by default, marks before seeding reactions, and only the asked closer or Ron answers', () => {
  const src = fs.readFileSync(path.join(__dirname, '..', 'index.js'), 'utf8');
  assert.ok(src.includes("process.env.LOST_REASON_ASK_MODE === 'live'"));
  const ask = src.slice(src.indexOf('async function askClosersForLostReasons('), src.indexOf('async function handleLostReasonAskReaction('));
  assert.ok(ask.indexOf('if (!live)') < ask.indexOf('chat.postMessage'));
  assert.ok(ask.indexOf('upsertKnowledge(') > ask.indexOf('chat.postMessage') && ask.indexOf('upsertKnowledge(') < ask.indexOf('reactions.add'));
  assert.ok(ask.includes("reportUnmappedClosers('Lost reason ask', unmapped)"));
  const handler = src.slice(src.indexOf('async function handleLostReasonAskReaction('));
  assert.ok(handler.indexOf('event.user !== payload.closer_slack_id && event.user !== RON_SLACK_ID') < handler.indexOf('writeLostReasonToPortal('));
  assert.ok(src.includes('lostReasonFill.ASK_EMOJIS.has(baseEmoji)') && src.includes('msg.metadata?.event_type === lostReasonFill.ASK_EVENT'));
});

t('index.js has the boot run-once, claimed before it runs and called at boot', () => {
  const src = fs.readFileSync(path.join(__dirname, '..', 'index.js'), 'utf8');
  const body = src.slice(src.indexOf('async function runLostReasonFillOnceIfRequested()'));
  assert.ok(body.indexOf('claimRunOnce(') > 0 && body.indexOf('claimRunOnce(') < body.indexOf('await runLostReasonFill('));
  assert.ok(src.includes("runLostReasonFillOnceIfRequested().catch("));
});

t('a marker says unclear only when REVI read the call and wrote no reason', () => {
  assert.strictEqual(lr.markerState(JSON.stringify({ lost_reason: null, status: 'unclear' })), 'unclear');
  assert.strictEqual(lr.markerState({ lost_reason: null, evidence: 'x' }), 'unclear');
  assert.strictEqual(lr.markerState(JSON.stringify({ lost_reason: 'budget', status: 'filled' })), 'settled');
  assert.strictEqual(lr.markerState(JSON.stringify({ lost_reason: null, status: 'already_filled' })), 'settled');
  for (const v of ['asked|2026-12-21', '', null, undefined, 7]) assert.strictEqual(lr.markerState(v), 'settled');
});

t('an outcome marked unclear on an earlier run is not read again but can still be asked about', async () => {
  let calls = 0;
  const markers = new Map([['lost-reason:a1', 'unclear'], ['lost-reason:a2', 'settled'], ['lost-reason:a3', true]]);
  const w = world({
    outcomes: [outcome('a1'), outcome('a2'), outcome('a3')],
    appts: ['a1', 'a2', 'a3'].map((id) => ({ ...appt(id), closer_id: 'c@example.com' })),
    scores: [score()],
    answer: () => { calls += 1; return '{"lost_reason":"budget"}'; },
    markers,
  });
  const { tally, items } = await lr.run(w.deps, { dryRun: false, now: NOW });
  assert.strictEqual(calls, 0);
  assert.strictEqual(w.written.length, 0);
  assert.strictEqual(w.saved.length, 0);
  assert.strictEqual(tally.candidates, 0);
  assert.deepStrictEqual(items.map((i) => [i.appointmentId, i.status]), [['a1', 'unclear']]);
  const pick = (asked) => lr.pickAsks(items, { now: NOW, asked, slackIdFor: () => 'U1' }).asks.map((a) => a.appointmentId);
  assert.deepStrictEqual(pick(new Set()), ['a1']);
  assert.deepStrictEqual(pick(new Set(['a1'])), []);
});

t('an ask marker reads as asked or reminded, and anything else is not a marker', () => {
  assert.deepStrictEqual(lr.parseAskMarker('asked|2026-12-28T22:00:02.940Z'), { status: 'asked', askedAt: Date.parse('2026-12-28T22:00:02.940Z'), remindedAt: null });
  assert.deepStrictEqual(lr.parseAskMarker('reminded|2026-12-30T22:00:00.000Z|2026-12-28T22:00:02.940Z'),
    { status: 'reminded', askedAt: Date.parse('2026-12-28T22:00:02.940Z'), remindedAt: Date.parse('2026-12-30T22:00:00.000Z') });
  for (const v of ['asked|', 'reminded|2026-12-30T22:00:00Z', 'sent|3', '', null, undefined]) assert.strictEqual(lr.parseAskMarker(v), null);
});

t('business days are counted on the Costa Rica calendar and skip the weekend', () => {
  const at = (s) => Date.parse(s);
  // Asked Monday 16:00 CR (22:00 UTC).
  assert.strictEqual(lr.businessDaysBetween(at('2026-12-28T22:00:00Z'), at('2026-12-28T23:00:00Z')), 0);
  assert.strictEqual(lr.businessDaysBetween(at('2026-12-28T22:00:00Z'), at('2026-12-29T22:00:00Z')), 1);
  assert.strictEqual(lr.businessDaysBetween(at('2026-12-28T22:00:00Z'), at('2026-12-30T22:00:00Z')), 2);
  // Asked Friday: Saturday and Sunday do not count, Tuesday is the second day.
  assert.strictEqual(lr.businessDaysBetween(at('2026-12-18T22:00:00Z'), at('2026-12-20T22:00:00Z')), 0);
  assert.strictEqual(lr.businessDaysBetween(at('2026-12-18T22:00:00Z'), at('2026-12-21T22:00:00Z')), 1);
  assert.strictEqual(lr.businessDaysBetween(at('2026-12-18T22:00:00Z'), at('2026-12-22T22:00:00Z')), 2);
  // 03:00 UTC Tuesday is still Monday night in Costa Rica.
  assert.strictEqual(lr.crDay(at('2026-12-29T03:00:00Z')), '2026-12-28');
  assert.strictEqual(lr.crWeekday(at('2026-12-29T03:00:00Z')), 1);
});

t('one reminder after two business days, then the weekly list, and an answered question is left alone', () => {
  const now = Date.parse('2026-12-30T22:00:00Z');
  const open = new Map(['due', 'fresh', 'waiting', 'old'].map((id) => [id, { outcome: 'lost', closerId: 'c@example.com', prospectName: 'P', callAt: null }]));
  const markers = [
    { appointmentId: 'due', value: 'asked|2026-12-28T22:00:00.000Z' },
    { appointmentId: 'fresh', value: 'asked|2026-12-29T22:00:00.000Z' },
    { appointmentId: 'answered', value: 'asked|2026-12-20T22:00:00.000Z' },
    { appointmentId: 'waiting', value: 'reminded|2026-12-23T22:00:00.000Z|2026-12-21T22:00:00.000Z' },
    { appointmentId: 'answered2', value: 'reminded|2026-12-23T22:00:00.000Z|2026-12-21T22:00:00.000Z' },
    { appointmentId: 'old', value: 'reminded|2026-11-05T22:00:00.000Z|2026-11-03T22:00:00.000Z' },
    { appointmentId: 'due', value: 'not a marker' },
  ];
  const r = lr.pickAskFollowUps(markers, { now, open });
  assert.deepStrictEqual(r.remind.map((x) => x.appointmentId), ['due']);
  assert.deepStrictEqual(r.waiting.map((x) => x.appointmentId), ['waiting']);
  assert.strictEqual(r.remind[0].askedAt, Date.parse('2026-12-28T22:00:00.000Z'));
  assert.strictEqual(r.remind[0].closerId, 'c@example.com');
  // Once reminded it is never reminded again, however long it waits.
  const later = lr.pickAskFollowUps([{ appointmentId: 'waiting', value: markers[3].value }], { now: now + 10 * 86400000, open });
  assert.deepStrictEqual([later.remind.length, later.waiting.length], [0, 1]);
});

t('the reminder is the same question with one line on top, and the weekly list counts per closer', () => {
  const base = { prospectName: 'Ana', callAt: '2026-12-01T19:00:00Z', outcome: 'disqualified', status: 'unclear' };
  const es = lr.buildAskMessage({ ...base, lang: 'es', reminder: true });
  assert.ok(es.startsWith('🔔 *Recordatorio:*') && es.endsWith(lr.buildAskMessage({ ...base, lang: 'es' })));
  assert.ok(lr.buildAskMessage({ ...base, lang: 'en', reminder: true }).startsWith('🔔 *Reminder:*'));
  const rows = [{ who: 'Jose Carranza', count: 2, oldestAskedAt: Date.parse('2026-12-21T22:00:00Z') }, { who: 'Ron Duarte', count: 1, oldestAskedAt: Date.parse('2026-12-28T22:00:00Z') }];
  const en = lr.buildAskDigest({ rows, lang: 'en' });
  assert.ok(en.includes('3 loss reason questions with no answer') && en.includes('*Jose Carranza*: 2, oldest asked on Dec 21'));
  assert.ok(lr.buildAskDigest({ rows: [rows[1]], lang: 'es' }).includes('1 pregunta de motivo sin responder'));
  for (const text of [es, en, lr.buildAskDigest({ rows, lang: 'es' })]) assert.ok(!/—|–/.test(text));
});

t('index.js follows up dry by default, marks the reminder before seeding reactions, and sends the list once a week', () => {
  const src = fs.readFileSync(path.join(__dirname, '..', 'index.js'), 'utf8');
  const fn = src.slice(src.indexOf('async function followUpLostReasonAsks('), src.indexOf("// The closer's tap on a question"));
  assert.ok(src.includes('await followUpLostReasonAsks();'));
  assert.ok(fn.includes("process.env.LOST_REASON_ASK_MODE === 'live'"));
  assert.ok(fn.indexOf('if (!live) continue;') > 0 && fn.indexOf('if (!live) continue;') < fn.indexOf('chat.postMessage'));
  assert.ok(fn.indexOf('`reminded|') > fn.indexOf('chat.postMessage') && fn.indexOf('`reminded|') < fn.indexOf('reactions.add'));
  assert.ok(fn.includes('event_type: lostReasonFill.ASK_EVENT'));
  assert.ok(fn.includes('lostReasonFill.needsReason(o)'));
  assert.ok(fn.includes('lostReasonFill.crWeekday(now) !== lostReasonFill.ASK_DIGEST_WEEKDAY'));
  assert.ok(fn.indexOf('if (sent && sent.length) return;') < fn.indexOf('channel: RON_SLACK_ID, text'));
  assert.ok(fn.includes("reportUnmappedClosers('Lost reason reminder', unmapped)"));
});

(async () => {
  for (const [name, fn] of tests) { await fn(); console.log(`ok - ${name}`); }
  console.log(`\n${tests.length} tests passed`);
})().catch((e) => { console.error(e); process.exit(1); });
