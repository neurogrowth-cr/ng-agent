// Wiring test for the daily business pulse.  Run:  node test/anomaly-pulse-wiring.test.js
//
// The pulse wording lives in lib/anomalyPulse.js, the metrics in index.js. A
// metric added to the registry without wording would reach people as a raw key,
// and a runner that went back to one DM per metric would undo the whole point.
const fs   = require('fs');
const path = require('path');
const P    = require('../lib/anomalyPulse');

const SRC = fs.readFileSync(process.argv[2] || path.join(__dirname, '..', 'index.js'), 'utf8');

let failures = 0;
const check = (label, ok, detail) => {
  if (ok) console.log(`ok   ${label}`);
  else { failures++; console.error(`FAIL ${label}${detail !== undefined ? `\n  ${JSON.stringify(detail)}` : ''}`); }
};

const regBlock = SRC.slice(SRC.indexOf('const METRIC_REGISTRY'), SRC.indexOf('async function runAnomalyDetection'));
const names = [...regBlock.matchAll(/name: '([^']+)'/g)].map(m => m[1]);
check('1a the registry was found', names.length >= 21, names.length);
check('1b every registry metric has pulse wording', names.filter(n => !P.METRICS[n]).length === 0, names.filter(n => !P.METRICS[n]));
check('1c no pulse wording for a metric that is gone', Object.keys(P.METRICS).filter(k => !names.includes(k)).length === 0,
  Object.keys(P.METRICS).filter(k => !names.includes(k)));

const i = SRC.indexOf('async function runAnomalyDetection');
const runner = SRC.slice(i, SRC.indexOf('\n}\n', i));
check('2a the runner classifies against yesterday', runner.includes('anomalyPulse.classify(') && runner.includes('anomalyPulse.parsePrev('));
check('2b one message per recipient, built by the pulse', runner.includes('anomalyPulse.buildPulse('));
check('2c the old per-metric DM is gone', !runner.includes('Anomaly detected'));
check('2d the stored row keeps the math for the weekly recap', /baseline \$\{snap\.mean\.toFixed\(2\)\}/.test(runner) && runner.includes('upsertKnowledge('));
check('2e a returned-to-normal reading is not stored as an alert', /status !== 'resolved'/.test(runner));

const j = SRC.indexOf('async function runWeeklySalesMarketingRecap');
const recap = SRC.slice(j, SRC.indexOf('\n}\n', j));
check('3a the weekly recap shows episodes in plain words', recap.includes('anomalyPulse.recapLines(anomalyRows)') && !recap.includes('σ-detection'));
check('3b the first recap of the month carries last month', /crDay <= 7[\s\S]*anomalyPulse\.monthlyBlock\(/.test(recap) && recap.includes('...movedMonth'));

console.log(failures ? `\n${failures} failure(s).` : '\nAll anomaly pulse wiring checks passed.');
process.exit(failures ? 1 : 0);
