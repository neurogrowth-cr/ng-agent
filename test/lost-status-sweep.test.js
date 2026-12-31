'use strict';
// Weekly Lost and No Fit status sweep (Ron, 2026-12-31). Plain node, no install.
const ls = require('../lib/lostStatusSweep');
let failures = 0;
function check(name, got, want) {
  const ok = JSON.stringify(got) === JSON.stringify(want);
  if (!ok) { failures++; console.error(`FAIL ${name}\n  got:  ${JSON.stringify(got)}\n  want: ${JSON.stringify(want)}`); }
  else console.log(`ok   ${name}`);
}
const NOW = Date.parse('2026-12-28T13:15:00Z');
const DAY = 24 * 3600 * 1000;
const LOST = ls.CONFIG.stages.lost, NOFIT = ls.CONFIG.stages.noFit;
let n = 0;
const card = (over = {}, tags = ['intake-done']) => ({ id: `o${++n}`, status: 'open', pipelineStageId: LOST,
  lastStageChangeAt: new Date(NOW - 5 * DAY).toISOString(), contact: { tags }, ...over });
const ids = (xs) => xs.length;

const sel = ls.selectSweep([
  card(), card({ pipelineStageId: NOFIT }),
  card({}, ['Call-Showed']),
  card({ lastStageChangeAt: new Date(NOW - 1 * DAY).toISOString() }),
  card({ lastStageChangeAt: null, updatedAt: null }),
  card({ pipelineStageId: '92245916-0622-4f46-aabc-6091b8af5fc0' }), // Strike 1
  card({ status: 'abandoned' }), card({ status: 'lost' }), card({ status: 'won' }),
  null, { status: 'open', pipelineStageId: LOST },
], { now: NOW });
check('select: open cards in Lost and No Fit past the grace are closed', ids(sel.abandon), 2);
check('select: a held call stays open, any letter case', ids(sel.held), 1);
check('select: moved under 48 h ago, or with no date, waits', ids(sel.recent), 2);
check('select: other columns and closed cards are never touched', ids(sel.foreign), 4);
check('select: every card to close is open and in one of the two columns',
  sel.abandon.every((o) => o.status === 'open' && ls.STAGE_IDS.has(o.pipelineStageId)), true);
const dup = card();
check('select: a card listed twice is closed once', ids(ls.selectSweep([dup, dup], { now: NOW }).abandon), 1);
check('select: nothing in, nothing out', ls.selectSweep(undefined, { now: NOW }), { abandon: [], held: [], recent: [], foreign: [] });
check('select: updatedAt stands in for a missing stage date',
  ids(ls.selectSweep([card({ lastStageChangeAt: null, updatedAt: new Date(NOW - 9 * DAY).toISOString() })], { now: NOW }).abandon), 1);
check('config: only the Lost and No Fit columns', [...ls.STAGE_IDS].sort(), ['49cd4227-204c-4052-af94-78b961e96fab', '8eff3fbb-3cc0-474f-bbe7-df4704e0a668']);

check('after: what must still be open', ls.expectedOpenAfter({ held: 20, recent: 3, failed: 1 }), 24);
const g = ls.evaluate({ mode: 'live', picked: 12, closed: 12, openAfter: 23, expectedAfter: 23 });
check('health: a clean run is green', g, { level: 'green', reasons: [] });
check('health: a failed close is red', ls.evaluate({ mode: 'live', picked: 12, closed: 11, failed: 1, openAfter: 24, expectedAfter: 24 }).level, 'red');
check('health: more open than expected after the run is red', ls.evaluate({ mode: 'live', picked: 12, closed: 12, openAfter: 30, expectedAfter: 23 }).reasons, ['quedan 30 abiertas y esperaba 23']);
check('health: fewer open than expected is fine (someone closed one meanwhile)', ls.evaluate({ mode: 'live', picked: 12, closed: 12, openAfter: 22, expectedAfter: 23 }).level, 'green');
check('health: over the cap is red and says nothing was closed', ls.evaluate({ mode: 'live', picked: 301, overCap: true }).reasons[0], '301 tarjetas abiertas, más del tope de 300: no cerré ninguna');
check('health: a card from another column in the search is red', ls.evaluate({ mode: 'live', foreign: 2 }).level, 'red');
check('health: a failed recheck is red', ls.evaluate({ mode: 'live', picked: 5, closed: 5, recheckFailed: true }).level, 'red');
check('health: dry run never compares the recount', ls.evaluate({ mode: 'dry_run', picked: 12, openAfter: 99, expectedAfter: 1 }).level, 'green');

check('line: live green', ls.verdictLine({ mode: 'live', picked: 12, closed: 12, held: 20, recent: 3, health: g }),
  '✅ ALL GREEN · Limpieza Lost y No Fit (live): cerradas como abandonadas 12. Siguen abiertas: 20 con llamada realizada, 3 movidas hace menos de 48 h.');
check('line: dry run says what it would do', /^✅ ALL GREEN · Limpieza Lost y No Fit \(dry_run\): se cerrarían 12\./.test(ls.verdictLine({ mode: 'dry_run', picked: 12, health: g })), true);
check('line: red names the reason first', /^⚠️ ISSUES · Limpieza Lost y No Fit \(live\): 1 no se pudieron cerrar\. Cerradas como abandonadas 11\./.test(
  ls.verdictLine({ mode: 'live', picked: 12, closed: 11, health: ls.evaluate({ mode: 'live', failed: 1 }) })), true);
check('line: no em dash, no undefined', /—|undefined|null|NaN/.test(ls.verdictLine({ mode: 'live', health: g })), false);

const SRC = require('fs').readFileSync(require('path').join(__dirname, '..', 'index.js'), 'utf8');
const block = SRC.slice(SRC.indexOf('async function runLostStatusSweep'), SRC.indexOf("wrapCronJob('runLostStatusSweep'"));
check('index: the job exists', block.length > 500, true);
check('index: it closes with the abandon call only', [/ghlAbandonOpportunity\(o\.id\)/.test(block), /ghlMoveOpportunityStage|ghlDeleteOpportunity|status:\s*'lost'|ghlAddContactTag|conversations\/messages/.test(block)], [true, false]);
check('index: over the cap closes nothing', /if \(mode === 'live' && !overCap\)/.test(block), true);
check('index: it reads the columns again after closing', /openAfter = \(await lostSweepReadOpen\(\)\)\.length/.test(block), true);
check('index: a GHL read failure reaches Ron and the cron log', [/no pude leer GHL/.test(block), /throw err;/.test(block)], [true, true]);
check('index: weekly, Monday 7:15 CR', /cron\.schedule\('15 7 \* \* 1', wrapCronJob\('runLostStatusSweep'/.test(SRC), true);
check('index: declared for the liveness audit', /runLostStatusSweep:\s+'15 7 \* \* 1'/.test(SRC), true);
check('index: unknown mode means off, default is live', [/LOST_SWEEP_MODE \|\| 'live'/.test(SRC), /\['live', 'dry_run', 'off'\]\.includes\(m\) \? m : 'off'/.test(SRC)], [true, true]);

if (failures > 0) { console.error(`\n${failures} check(s) failed`); process.exit(1); }
console.log('\nall checks passed');
