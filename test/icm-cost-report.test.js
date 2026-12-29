// Rules test for the ICM cost report's pricing math — the numbers Ron reads
// as dollars. Run:  node test/icm-cost-report.test.js
//
// Extracts the real pure block out of index.js rather than copying it, so the
// test can never drift from shipped behaviour (same approach as cron-liveness
// — index.js boots the Slack app on require).
const fs = require('fs');
const path = require('path');

const SRC = fs.readFileSync(process.argv[2] || path.join(__dirname, '..', 'index.js'), 'utf8');
const block = SRC.slice(
  SRC.indexOf('const ICM_MODEL_RATES'),
  SRC.indexOf('// ── end ICM pure block'),
);
if (!block) { console.error('FAIL: could not extract the ICM pure block'); process.exit(1); }

const { icmRates, icmCostUsd, icmSummarize, icmBySite, fmtUsd, fmtPct, icmBudgetThreshold, icmMonthProjection, icmCrYesterday, icmSpendFlag, icmDailySpendLines, icmUnloggedPad, icmLoggedLine } =
  new Function(`${block}; return { icmRates, icmCostUsd, icmSummarize, icmBySite, fmtUsd, fmtPct, icmBudgetThreshold, icmMonthProjection, icmCrYesterday, icmSpendFlag, icmDailySpendLines, icmUnloggedPad, icmLoggedLine };`)();

let failures = 0;
function check(label, actual, expected) {
  const ok = JSON.stringify(actual) === JSON.stringify(expected);
  if (!ok) { failures++; console.error(`FAIL ${label}\n  expected: ${JSON.stringify(expected)}\n  actual:   ${JSON.stringify(actual)}`); }
  else console.log(`ok   ${label}`);
}
const near = (a, b) => Math.abs(a - b) < 1e-9;

// ── 1. Prefix matching. Dated ids must resolve; unknown models must never
// price at $0 (that would silently hide spend from the report).
check('1a  dated haiku id resolves to haiku rates', icmRates('claude-haiku-4-5-20251001').in, 1);
check('1a2 haiku 5.5 prices at its own rates, not haiku 4.5 or the sonnet fallback', icmRates('claude-haiku-5-5').in, 0.1);
check('1b  sonnet-4-6 exact', icmRates('claude-sonnet-4-6').out, 15);
check('1c  sonnet-5 (AXON) resolves to its own row, not 4.6', icmRates('claude-sonnet-5').prefix, 'claude-sonnet-5');
// Sonnet 5 is $2 in / $10 out, 1h cache write 2x ($4), cache read 0.1x ($0.2).
// It shipped priced at Sonnet 4.6 rates, overstating AXON spend by 50%.
check('1f  sonnet-5 rates are $2/$10/$4/$0.2', (({ in: i, out, write, read }) => ({ in: i, out, write, read }))(icmRates('claude-sonnet-5')),
  { in: 2, out: 10, write: 4, read: 0.2 });
check('1g  sonnet-4-6 rates unchanged at $3/$15/$6/$0.3', (({ in: i, out, write, read }) => ({ in: i, out, write, read }))(icmRates('claude-sonnet-4-6')),
  { in: 3, out: 15, write: 6, read: 0.3 });
check('1i  every row has the 5-minute write at 1.25x input',
  ['claude-sonnet-4-6', 'claude-sonnet-5', 'claude-haiku-4-5', 'claude-haiku-5-5'].every((m) => { const r = icmRates(m); return near(r.write5m, r.in * 1.25); }), true);
// Cache writes by lifetime (2026-12-27): cw1h is the 1-hour part of cw.
check('1j  a row that does not say is priced whole at the 1-hour rate', near(icmCostUsd({ model: 'claude-sonnet-4-6', tin: 0, tout: 0, cw: 1e6, cr: 0 }).actual, 6), true);
check('1k  an all-5-minute write costs 1.25x input', near(icmCostUsd({ model: 'claude-sonnet-4-6', tin: 0, tout: 0, cw: 1e6, cr: 0, cw1h: 0 }).actual, 3.75), true);
check('1l  a mixed write prices each part at its own rate', near(icmCostUsd({ model: 'claude-sonnet-4-6', tin: 0, tout: 0, cw: 1e6, cr: 0, cw1h: 5e5 }).actual, 3 + 1.875), true);
check('1m  a 1-hour part larger than the write is capped at the write', near(icmCostUsd({ model: 'claude-sonnet-4-6', tin: 0, tout: 0, cw: 1e6, cr: 0, cw1h: 5e6 }).actual, 6), true);
check('1n  batch halves the 5-minute write too', near(icmCostUsd({ model: 'claude-sonnet-5', tier: 'batch', tin: 0, tout: 0, cw: 1e6, cr: 0, cw1h: 0 }).actual, 1.25), true);
check('1h  every row keeps write = 2x input and read = 0.1x input',
  ['claude-sonnet-4-6', 'claude-sonnet-5', 'claude-haiku-4-5', 'claude-haiku-5-5'].every((m) => { const r = icmRates(m); return near(r.write, r.in * 2) && near(r.read, r.in * 0.1); }), true);
check('1d  unknown model falls back to sonnet rates, not $0', icmRates('claude-opus-9').in, 3);
check('1e  null model does not throw', icmRates(null).in, 3);

// ── 2. Cost math against hand-computed dollars (rates: sonnet $3/$15,
// write 1h $6, read $0.3 per MTok).
const M = 1e6;
check('2a  1M plain input = $3 actual and uncached',
  (() => { const c = icmCostUsd({ model: 'claude-sonnet-4-6', tin: M, tout: 0, cw: 0, cr: 0 }); return near(c.actual, 3) && near(c.uncached, 3); })(), true);
check('2b  1M cache WRITE costs $6 actual vs $3 uncached (premium, not a saving)',
  (() => { const c = icmCostUsd({ model: 'claude-sonnet-4-6', tin: 0, tout: 0, cw: M, cr: 0 }); return near(c.actual, 6) && near(c.uncached, 3); })(), true);
check('2c  1M cache READ costs $0.30 actual vs $3 uncached (the 90% saving)',
  (() => { const c = icmCostUsd({ model: 'claude-sonnet-4-6', tin: 0, tout: 0, cw: 0, cr: M }); return near(c.actual, 0.3) && near(c.uncached, 3); })(), true);
check('2d  output tokens identical on both sides',
  (() => { const c = icmCostUsd({ model: 'claude-sonnet-4-6', tin: 0, tout: M, cw: 0, cr: 0 }); return near(c.actual, 15) && near(c.uncached, 15); })(), true);

// ── 3. Summarize over the REAL first post-ICM production turn (verified live
// 2026-09-03, agent_activity): 3 calls, and the cold write must make the cold
// call MORE expensive than uncached — savings only appear on reads.
const liveTurn = [
  { model: 'claude-sonnet-4-6', calls: 1, tin: 3, tout: 63,  cw: 19262, cr: 0 },
  { model: 'claude-sonnet-4-6', calls: 1, tin: 1, tout: 125, cw: 359,   cr: 19262 },
  { model: 'claude-sonnet-4-6', calls: 1, tin: 3, tout: 6,   cw: 1764,  cr: 17228 },
];
const t = icmSummarize(liveTurn);
check('3a  call count', t.calls, 3);
check('3b  hit rate = reads / total context', near(t.hitRate, (19262 + 17228) / (7 + 21385 + 36490)), true);
check('3c  the two read-heavy calls net a saving overall', t.saved > 0, true);
check('3d  cold-cache-only rows cost MORE than uncached (write premium is honest)',
  icmSummarize([liveTurn[0]]).saved < 0, true);

check('2e  sonnet-5 1M in + 1M out = $12 (was $18 at the stale 4.6 rates)',
  near(icmCostUsd({ model: 'claude-sonnet-5', tin: M, tout: M, cw: 0, cr: 0 }).actual, 12), true);

// ── 5. Per-call-site split. A manual laptop run (AXON copy_lab) must never
// read as scheduled cron spend, and splitting must not move the fleet total.
const axonRows = [
  { model: 'claude-sonnet-5', site: 'chat_loop', calls: 1, tin: 1000, tout: 500,  cw: 0,    cr: 20000 },
  { model: 'claude-sonnet-5', site: 'chat_loop', calls: 1, tin: 2000, tout: 400,  cw: 5000, cr: 0 },
  { model: 'claude-sonnet-5', site: 'copy_lab',  calls: 1, tin: M,    tout: M,    cw: 0,    cr: 0 },
  { model: 'claude-sonnet-5', site: 'onboarding_probe', calls: 1, tin: 10, tout: 10, cw: 0, cr: 0 },
  { model: 'claude-sonnet-5', calls: 1, tin: 5, tout: 5, cw: 0, cr: 0 },
];
const sites = icmBySite(axonRows);
const bySiteKey = Object.fromEntries(sites.map((s) => [s.site, s]));
check('5a  chat_loop is labelled Chat/crons', bySiteKey.chat_loop.label, 'Chat/crons');
check('5b  copy_lab is labelled Copy lab (manual)', bySiteKey.copy_lab.label, 'Copy lab (manual)');
check('5c  unknown site keeps its own name', bySiteKey.onboarding_probe.label, 'onboarding_probe');
check('5d  rows with no site land in untagged, never dropped', bySiteKey.untagged.calls, 1);
check('5e  calls counted per site', [bySiteKey.chat_loop.calls, bySiteKey.copy_lab.calls], [2, 1]);
check('5f  sorted by spend, biggest first', sites[0].site, 'copy_lab');
const whole = icmSummarize(axonRows);
check('5g  site totals sum to the unsplit total (fleet number cannot move)',
  near(sites.reduce((a, s) => a + s.actual, 0), whole.actual) && near(sites.reduce((a, s) => a + s.uncached, 0), whole.uncached)
  && sites.reduce((a, s) => a + s.calls, 0) === whole.calls, true);
check('5h  hit rate is per site, not the blended figure', near(bySiteKey.copy_lab.hitRate, 0) && bySiteKey.chat_loop.hitRate > 0.7, true);
check('5i  empty input gives no lines', icmBySite([]), []);

// ── 6. Kai (ng-automation) call sites. Live replies and the portal voice
// preview must read as separate lines; Kai's Haiku classifier and Sonnet 4.6
// drafter both price at their real rates, never the fallback.
const kaiSites = Object.fromEntries(icmBySite([
  { model: 'claude-sonnet-4-6', site: 'kai_draft', calls: 10, tin: 20000, tout: 3000, cw: 0, cr: 0 },
  { model: 'claude-haiku-4-5-20251001', site: 'kai_classify', calls: 10, tin: 15000, tout: 800, cw: 0, cr: 0 },
  { model: 'claude-sonnet-4-6', site: 'kai_preview_draft', calls: 2, tin: 4000, tout: 600, cw: 0, cr: 0 },
  { model: 'claude-haiku-4-5-20251001', site: 'kai_preview_classify', calls: 2, tin: 3000, tout: 160, cw: 0, cr: 0 },
]).map((s) => [s.site, s]));
check('6a  kai sites carry readable labels',
  [kaiSites.kai_draft.label, kaiSites.kai_classify.label, kaiSites.kai_preview_draft.label, kaiSites.kai_preview_classify.label],
  ['Reply drafts', 'Intent classifier', 'Voice preview drafts', 'Voice preview classifier']);
check('6d  kai follow-up sites carry readable labels (ng-automation #31)',
  icmBySite([
    { model: 'claude-sonnet-4-6', site: 'kai_follow_up', calls: 1, tin: 100, tout: 10, cw: 0, cr: 0 },
    { model: 'claude-haiku-4-5-20251001', site: 'kai_follow_up_check', calls: 1, tin: 100, tout: 10, cw: 0, cr: 0 },
  ]).map((s) => s.label).sort(), ['Follow-up drafts', 'Follow-up thread check']);
check('6b  kai classifier prices at haiku rates ($0.015 in + $0.004 out)', near(kaiSites.kai_classify.actual, 0.019), true);
check('6c  kai drafter prices at sonnet-4-6 rates ($0.06 in + $0.045 out)', near(kaiSites.kai_draft.actual, 0.105), true);


// ── 7. Daily AI SPEND post. Costa Rica is UTC-6 all year: "yesterday" is the
// CR calendar day, and "usual" compares against the 7 CR days before it.
const w1 = icmCrYesterday(new Date('2026-09-30T14:05:00Z'));
check('7a  yesterday label is the CR date', w1.label, '2026-09-29');
check('7b  window is CR midnight to CR midnight (06:00 UTC)', [w1.yStart, w1.yEnd], ['2026-09-29T06:00:00.000Z', '2026-09-30T06:00:00.000Z']);
check('7c  prior window is the 7 days before', w1.priorStart, '2026-09-22T06:00:00.000Z');
check('7d  late CR evening still counts the CR day, not the UTC day', icmCrYesterday(new Date('2026-10-01T03:00:00Z')).label, '2026-09-29');
check('7e  1.5x and $0.50 over is flagged', icmSpendFlag(3.4, 1.6), '2.1x usual');
check('7f  tiny agent doubling is NOT flagged (under $0.50 over)', icmSpendFlag(0.6, 0.28), null);
check('7g  +$1 at 1.3x is NOT flagged', icmSpendFlag(4.3, 3.3), null);
check('7h  new spend with no usual is flagged once it reaches $0.50', [icmSpendFlag(0.7, 0), icmSpendFlag(0.3, 0)], ['new spend', null]);
check('7i  a quiet day is never flagged', icmSpendFlag(0.1, 2), null);
const sum = (actual, calls, hitRate = 0) => ({ actual, calls, hitRate });
const post = icmDailySpendLines({
  date: '2026-09-29',
  agents: [
    { label: 'Max', y: sum(3.4, 212, 0.71), usual: 1.6, sites: [{ label: 'agent_loop', actual: 2.1 }, { label: 'lead_briefing', actual: 0.6 }] },
    { label: 'Kai', y: sum(0.31, 38), usual: 0.28, sites: [] },
    { label: 'REVI', y: sum(0, 0), usual: 0.15, sites: [] },
  ],
  mtd: { logged: 41.68, pad: 1.25, est: 52.1, budget: 70, projection: 64 },
}).join('\n');
check('7j  header names the date', post.startsWith('`AI SPEND: 2026-09-29`'), true);
check('7k  issues line names only the flagged agent', post.includes('⚠️ ISSUES: Max 2.1x usual') && !/ISSUES:.*Kai/.test(post), true);
check('7l  per-agent line carries yesterday, usual, calls and cache', post.includes('• Max: $3.40 (usual $1.60) · 212 calls · cache 71% ⚠️'), true);
check('7m  top call sites listed under the agent', post.includes('top: agent_loop $2.10 · lead_briefing $0.60'), true);
check('7n  an agent with no calls shows no cache figure', post.includes('• REVI: $0.00 (usual $0.15) · 0 calls\n'), true);
check('7o  month to date against the budget', post.includes('• $52.10 of $70.00 budget (74%) · on pace for $64.00 by month end'), true);
check('7p  total line sums every agent', post.includes('• Total: $3.71 (usual $2.03)'), true);
const quiet = icmDailySpendLines({ date: 'd', agents: [{ label: 'Kai', y: sum(0.3, 30), usual: 0.28, sites: [] }], mtd: null }).join('\n');
check('7q  quiet day says so and has no issues line', quiet.includes('✅ Every agent within its usual range') && !quiet.includes('ISSUES'), true);
const noBudget = icmDailySpendLines({ date: 'd', agents: [], mtd: { logged: 8, pad: 1.25, est: 10, budget: 0, projection: 30 } }).join('\n');
check('7r  no budget set still shows month to date', noBudget.includes('• $10.00 · on pace for $30.00 by month end (no budget set)'), true);
const broken = icmDailySpendLines({ date: 'd', agents: [], mtd: null, problems: ['REVI: timeout'] }).join('\n');
check('7s  an unreachable source is named, never silently dropped', broken.includes('⚠️ Sources unreachable: REVI: timeout'), true);
check('7t  no em dashes in the post', /—/.test(post + quiet + noBudget), false);

// ── 4. Formatting. Slack lines Ron reads.
check('4a  usd', fmtUsd(1.005), '$1.00');
check('4b  pct rounds', fmtPct(0.666), '67%');
check('4c  empty summarize is all zeros, no NaN', (() => { const z = icmSummarize([]); return z.actual === 0 && z.hitRate === 0; })(), true);

// ── 5. Budget headroom alert. Silent below 60%, then the highest threshold
// crossed; a missing budget never alerts.
check('5a  below 60% is silent', icmBudgetThreshold(59, 100), 0);
check('5b  exactly 60% trips the first threshold', icmBudgetThreshold(60, 100), 0.6);
check('5c  90% reports 85%, not 60%', icmBudgetThreshold(90, 100), 0.85);
check('5d  over budget reports 100%', icmBudgetThreshold(130, 100), 1);
check('5e  no budget never alerts', icmBudgetThreshold(500, 0), 0);
check('5f  halfway through a 30-day month doubles', near(icmMonthProjection(30, new Date(Date.UTC(2026, 8, 16))), 60), true);
check('5g  first minutes of the month do not explode', icmMonthProjection(1, new Date(Date.UTC(2026, 9, 1, 0, 1))) < 1000, true);

// ── 7. The pad ends with 2026, and the dashboard's models have their own rates.
const dec = new Date(Date.UTC(2026, 11, 29, 15));
const jan = new Date(Date.UTC(2027, 0, 1, 0, 5));
check('7a  December 2026 pads by 1.6', icmUnloggedPad(dec, {}), 1.6);
check('7b  December honors API_BUDGET_UNLOGGED_PAD', icmUnloggedPad(dec, { API_BUDGET_UNLOGGED_PAD: '1.25' }), 1.25);
check('7c  January 2027 has no pad', icmUnloggedPad(jan, {}), 1);
check('7d  the old variable does not pad 2027', icmUnloggedPad(jan, { API_BUDGET_UNLOGGED_PAD: '1.6' }), 1);
check('7e  API_BUDGET_PAD can pad 2027', icmUnloggedPad(jan, { API_BUDGET_PAD: '1.1' }), 1.1);
check('7f  a bad or under-1 value is no pad', [icmUnloggedPad(jan, { API_BUDGET_PAD: 'x' }), icmUnloggedPad(jan, { API_BUDGET_PAD: '0.5' })], [1, 1]);
check('7g  the last second of 2026 UTC still pads', icmUnloggedPad(new Date(Date.UTC(2026, 11, 31, 23, 59, 59)), {}), 1.6);
check('7h  padded line names the pad', icmLoggedLine(100, 1.6), 'logged $100.00 + 60% for spend the tables miss');
check('7i  unpadded line says so', icmLoggedLine(100, 1), 'logged by the agents and the dashboard, no pad');
check('7j  opus 5.5 has its own rates', (({ prefix, in: i, out, write, write5m, read }) => ({ prefix, i, out, write, write5m, read }))(icmRates('claude-opus-5-5')), { prefix: 'claude-opus-5-5', i: 4, out: 20, write: 8, write5m: 5, read: 0.2 });
check('7k  sonnet 5.5 is not priced as sonnet 5', icmRates('claude-sonnet-5-5').read, 0.1);
check('7l  sonnet 5 keeps its row', icmRates('claude-sonnet-5').read, 0.2);
check('7m  1M opus input and 0.1M output cost 6', near(icmCostUsd({ model: 'claude-opus-5-5', tin: 1e6, tout: 1e5, cw: 0, cr: 0 }).actual, 6), true);
const unpadded = icmDailySpendLines({ date: 'd', agents: [], mtd: { logged: 50, pad: 1, est: 50, budget: 200, projection: 100 } }).join('\n');
check('7n  daily post without a pad says so', unpadded.includes('Logged by the agents and the dashboard, no pad') && !unpadded.includes('usage tables miss'), true);
const src = SRC;
check('7o  the budget check counts the dashboard', /await add\('Dashboard', \(\) => icmAgentAggregates\('dash', monthStart/.test(src), true);
check('7p  the budget check takes its pad from icmUnloggedPad', (src.match(/icmUnloggedPad\(now, process\.env\)/g) || []).length, 2);

if (failures) { console.error(`\n${failures} failure(s)`); process.exit(1); }
console.log('\nall checks passed');
