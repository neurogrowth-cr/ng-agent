// Rules test for the daily business pulse.  Run:  node test/anomaly-pulse.test.js
//
// On 2026-12-18 Ron's DM held six "Anomaly detected" messages for one good day:
// two sales arrived as three alerts, every line carried sigmas, and good news
// looked like an alarm. The pulse must say each fact once, in plain words.
const P = require('../lib/anomalyPulse');

let failures = 0;
const check = (label, ok, detail) => {
  if (ok) console.log(`ok   ${label}`);
  else { failures++; console.error(`FAIL ${label}${detail !== undefined ? `\n  ${JSON.stringify(detail)}` : ''}`); }
};
const snap = (metric, value, mean, stdDev) => ({ metric, value, mean, stdDev, z: (value - mean) / stdDev, sampleSize: 28 });
const item = (s, prev = null) => ({ metric: s.metric, label: s.metric, status: P.classify(s, prev), snap: s });

// 1. Opening an episode
check('1a strong and new opens', P.classify(snap('revenue_won_7d', 16994, 2927.82, 3960.9), null) === 'new');
check('1b under 2 sigma stays quiet', P.classify(snap('show_rate_7d', 0.6667, 0.88, 0.13), null) === null);
check('1c one sale on a quiet day is not an anomaly', P.classify(snap('iclosed_sales_yest', 1, 0.18, 0.48), null) === null);
check('1d two sales is', P.classify(snap('iclosed_sales_yest', 2, 0.18, 0.48), null) === 'new');

// 2. Say it once
const up = { dir: 'up', z: 2.5 };
check('2a same direction next day is ongoing', P.classify(snap('revenue_won_7d', 12000, 2927.82, 3960.9), up) === 'ongoing');
check('2b stays open down to 1.5 sigma', P.classify(snap('revenue_won_7d', 9500, 2927.82, 3960.9), up) === 'ongoing');
check('2c good news that grows is not re-sent', P.classify(snap('revenue_won_7d', 30000, 2927.82, 3960.9), up) === 'ongoing');
check('2d bad news that grows a full sigma is', P.classify(snap('phase1_cycle_days_p50', 43, 23.68, 5.1), { dir: 'up', z: 2.1 }) === 'worse');
check('2e bad episode back in range resolves', P.classify(snap('phase1_cycle_days_p50', 24, 23.68, 5.1), { dir: 'up', z: 2.1 }) === 'resolved');
check('2f good episode ending says nothing', P.classify(snap('revenue_won_7d', 3000, 2927.82, 3960.9), up) === null);
check('2g a strong flip is a new episode', P.classify(snap('leads_total_7d', 10, 49.43, 16.48), { dir: 'up', z: 2.2 }) === 'new');

// 3. Reading yesterday's stored row
const prev = P.parsePrev('Sales won (yesterday) ↑ 2 (baseline 0.18 ± 0.48, +3.83σ on n=28)');
check('3a direction and size', prev.dir === 'up' && prev.z === 3.83, prev);
check('3b negative sigma reads as size', P.parsePrev('Show rate ↓ 0.6667 (baseline 0.88 ± 0.13, -1.57σ on n=27)').z === 1.57);
check('3c junk is null', P.parsePrev('nothing here') === null && P.parsePrev(null) === null);

// 4. Tone
check('4a cost up is bad, cost down is good', P.toneOf('cpa_true_7d', 'up') === 'bad' && P.toneOf('cpa_true_7d', 'down') === 'good');
check('4b unknown metric is something to watch', P.toneOf('brand_new_metric', 'up') === 'bad');

// 5. The message for 2026-12-18
const today = [
  item(snap('ghl_new_contacts_today', 17, 7.07, 4.27)),
  item(snap('iclosed_calls_booked_yest', 4, 1.29, 1.15)),
  item(snap('iclosed_sales_yest', 2, 0.18, 0.48)),
  item(snap('roas_meta_7d', 34.07, 8.04, 10.8)),
  item(snap('revenue_won_7d', 16994, 2927.82, 3960.9)),
];
const msg = P.buildPulse(today, { lang: 'en', now: new Date('2026-12-18T12:00:00Z') });
console.log('\n' + msg + '\n');
check('5a one sales line carries the three sales facts', msg.split('\n').filter(l => l.includes('*Sales:*')).length === 1
  && /2 deals closed yesterday.*\$34\.07 per \$1.*\$16,994 won/.test(msg));
check('5b plain numbers with the normal', msg.includes('17 new leads yesterday (normal is about 7.1)'));
check('5c no math words', !/σ|baseline|sigma|n=/.test(msg), msg);
check('5d good news only: no watch section', msg.includes('GOOD NEWS') && !msg.includes('KEEP AN EYE ON'));
check('5e header carries the Costa Rica date', /Business pulse · .*Dec.*18/.test(msg), msg.split('\n')[0]);
check('5f no em dashes', !msg.includes('—'));

// 6. Watch, worse, resolved, and Spanish
const bad = [
  item(snap('show_rate_7d', 0.55, 0.88, 0.13)),
  item(snap('phase1_cycle_days_p50', 43, 23.68, 5.1), { dir: 'up', z: 2.1 }),
  item(snap('fulfillment_days_to_launch_avg', 22, 21.54, 3.52), { dir: 'up', z: 1.9 }),
];
const es = P.buildPulse(bad, { lang: 'es', now: new Date('2026-12-18T12:00:00Z') });
console.log(es + '\n');
check('6a watch line carries what to check', /PARA VIGILAR[\s\S]*55% de las llamadas agendadas se presentó esta semana \(lo normal es cerca de 88%\)\. Revisar los recordatorios/.test(es), es);
check('6b worse is flagged', /Fase 1 está tomando 43 días.*Va empeorando\./.test(es));
check('6c resolved has its own section', /DE VUELTA A LO NORMAL[\s\S]*los lanzamientos están tomando 22 días/i.test(es));
check('6d Spanish header', es.startsWith('*Pulso del negocio · '));

// 7. Silence
check('7a only ongoing episodes: no message', P.buildPulse([item(snap('revenue_won_7d', 12000, 2927.82, 3960.9), up)]) === null);
check('7b no items: no message', P.buildPulse([]) === null);

// 8. Every metric entry is complete
for (const [k, m] of Object.entries(P.METRICS)) {
  const ok = P.GROUPS[m.group] && ['higher', 'lower'].includes(m.better) && m.en.includes('{v}') && m.es.includes('{v}')
    && ['count', 'money', 'money2', 'pct', 'days'].includes(m.fmt);
  if (!ok) check(`8 ${k} entry is complete`, false, m);
}
check('8 all metric entries complete', true);

// 9. Episodes for the weekly recap and the monthly block
const row = (metric, date, arrow, value, mean, z) => ({ key: `anomaly:${metric}:${date}`, value: `Label ${arrow} ${value} (baseline ${mean} ± 1.00, ${z}σ on n=28)\nold narration sentence` });
const rows = [
  row('cpa_true_7d', '2026-11-15', '↑', 610, 361.97, '+1.60'),
  row('cpa_true_7d', '2026-11-16', '↑', 742, 361.97, '+2.40'),
  row('cpa_true_7d', '2026-11-17', '↑', 655, 361.97, '+1.80'),
  row('cpa_true_7d', '2026-11-20', '↑', 700, 361.97, '+2.10'),          // gap: a second episode
  row('revenue_won_7d', '2026-11-30', '↑', 16994, 2927.82, '+3.55'),
  row('revenue_won_7d', '2026-12-01', '↑', 15000, 2927.82, '+3.05'),    // runs across the month end
  row('show_rate_7d', '2026-11-08', '↓', 0.6667, 0.88, '-1.57'),        // never reached 2 sigma
  { key: 'anomaly:broken', value: 'no arrow' },
];
const eps = P.episodesFromRows(rows);
check('9a consecutive days are one episode, a gap starts another', eps.filter(e => e.metric === 'cpa_true_7d').map(e => e.days).join(',') === '3,1', eps);
check('9b an episode keeps its peak reading', eps.find(e => e.metric === 'cpa_true_7d' && e.days === 3).value === 742);
check('9c month boundary does not split an episode', eps.find(e => e.metric === 'revenue_won_7d').days === 2);
const month = P.monthlyBlock(rows, { month: '2026-11' });
console.log('\n' + month.join('\n') + '\n');
check('9d weak episodes are left out', !month.join('\n').includes('showed up'));
check('9e header counts watch and good', month[0].includes('3 episodes, 2 to watch, 1 good news'), month[0]);
check('9f things to watch come first, longest first', /^• Watch · Ad cost: each closed deal cost \$742 .*Nov 15 to Nov 17 \(3 days\)$/.test(month[1]), month[1]);
check('9g good news is labelled', month.some(l => l.startsWith('• Good · Sales: $16,994 won')));
check('9h plain words only', !/σ|baseline/.test(month.join('\n')));
check('9i no episodes: no block', P.monthlyBlock([], { month: '2026-11' }).length === 0 && P.recapLines([]).length === 0);
check('9j the weekly lines cap at the limit', P.recapLines(rows, { limit: 2 }).length === 3 && P.recapLines(rows, { limit: 2 })[2] === '(+1 smaller ones)');

console.log(failures ? `\n${failures} failure(s).` : '\nAll anomaly pulse checks passed.');
process.exit(failures ? 1 : 0);
