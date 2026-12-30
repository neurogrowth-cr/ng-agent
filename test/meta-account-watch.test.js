// Meta ad account billing watch. Plain node, no install.
const fs = require('fs');
const path = require('path');
const w = require('../lib/metaAccountWatch');

let failures = 0;
function check(name, got, want) {
  const ok = JSON.stringify(got) === JSON.stringify(want);
  if (!ok) failures++;
  console.log(`${ok ? 'ok  ' : 'FAIL'} ${name}${ok ? '' : `: got ${JSON.stringify(got)}, want ${JSON.stringify(want)}`}`);
}
const t = (iso) => Date.parse(iso);
const throws = (fn) => { try { fn(); return false; } catch { return true; } };
const read = (status, balance = '90019', currency = 'USD') => w.parseReading({ account_status: status, balance, currency });

// 1. A reading is a reading, never a guess.
check('cents become dollars', read(3), { status: 3, balanceUsd: 900.19 });
check('zero balance is not shown', read(1, '0').balanceUsd, null);
check('missing balance is not shown', w.parseReading({ account_status: 3, currency: 'USD' }).balanceUsd, null);
check('other currency is not guessed', read(3, '90019', 'JPY').balanceUsd, null);
check('Meta error throws', throws(() => w.parseReading({ error: { message: 'expired' } })), true);
check('no status throws', throws(() => w.parseReading({ balance: '1' })), true);
check('empty body throws', throws(() => w.parseReading(null)), true);
check('unknown status counts as stopped', w.statusInfo(555).level, 'stopped');

// 2. Replay of 2026-12-23: active, stopped 7:40 PM CR, polled every 15 minutes, paid on the 26th.
const sent = [];
let state = null;
for (let now = t('2026-12-23T20:00Z'); now <= t('2026-12-26T18:00Z'); now += 15 * 60 * 1000) {
  const status = now >= t('2026-12-24T01:40Z') && now < t('2026-12-26T17:00Z') ? 3 : 1;
  const out = w.decide(state, read(status), now);
  state = JSON.parse(JSON.stringify(out.state));
  if (out.kind) sent.push([out.kind, w.fmtCR(now)]);
}
check('one alert, one reminder a day at 9 AM, one recovery', sent, [
  ['stopped', '23 de diciembre, 7:45 p. m.'],
  ['reminder', '24 de diciembre, 9:00 a. m.'],
  ['reminder', '25 de diciembre, 9:00 a. m.'],
  ['reminder', '26 de diciembre, 9:00 a. m.'],
  ['recovered', '26 de diciembre, 11:00 a. m.'],
]);

// 3. First run and transitions.
const now = t('2026-12-30T18:00Z');
check('first run, active: silent', w.decide(null, read(1), now).kind, null);
const first = w.decide(null, read(3), now);
check('first run, already stopped: alerts', first.kind, 'stopped');
check('first run claims no start time', first.state.since, null);
check('grace is its own warning', w.decide({ status: 1 }, read(9), now).kind, 'grace');
check('grace is not repeated', w.decide({ status: 9, since: now, notifiedAt: now }, read(9), now + 48 * 36e5).kind, null);
check('grace to stopped alerts again', w.decide({ status: 9, since: now, notifiedAt: now }, read(3), now + 36e5).kind, 'stopped');
const early = t('2026-12-30T12:00Z'); // 6 AM CR
check('6 AM alert is not repeated at 9 AM', w.decide({ status: 3, since: early, notifiedAt: early }, read(3), early + 3 * 36e5).kind, null);

// 4. Failed reads: third in a row alarms, once a day, and the known status survives.
let f = { status: 3, since: 1, notifiedAt: 2 };
const kinds = [];
for (let i = 0; i < 6; i++) { const o = w.decideFailure(f, now + i * 9e5); f = o.state; kinds.push(o.kind); }
check('alarm on the third failure only', kinds, [null, null, 'broken', null, null, null]);
check('failure keeps the last status', [f.status, f.since, f.notifiedAt], [3, 1, 2]);
check('a good read clears failures', w.decide(f, read(3), now).state.failures, 0);
check('after failures from a cold start, a bad status still alerts', w.decide(w.decideFailure(null, now).state, read(3), now).kind, 'stopped');

// 5. Texts.
const st = { status: 3, since: t('2026-12-24T01:45Z'), failures: 3 };
const texts = {
  stopped: w.render('stopped', { reading: read(3), state: st, now }),
  firstRun: w.render('stopped', { reading: read(3), state: first.state, now }),
  reminder: w.render('reminder', { reading: read(3), state: st, now }),
  disabled: w.render('stopped', { reading: read(2, null), state: st, now }),
  grace: w.render('grace', { reading: read(9), state: st, now }),
  recovered: w.render('recovered', { reading: read(1), state: st, wasSince: st.since, now }),
  recoveredNoStart: w.render('recovered', { reading: read(1), state: st, wasSince: null, now }),
  broken: w.render('broken', { reading: null, state: st, now, error: 'timeout' }),
};
for (const [k, v] of Object.entries(texts)) {
  check(`${k}: clean`, /undefined|null|NaN|\[object Object\]|[\u2013\u2014]/.test(v), false);
}
check('stopped: verdict line', texts.stopped.startsWith('🔴 *ANUNCIOS DE META DETENIDOS*'), true);
check('stopped: amount and time', texts.stopped.includes('$900.19') && texts.stopped.includes('23 de diciembre, 7:45 p. m.'), true);
check('first run: says it did not see the start', texts.firstRun.includes('Ya estaba así'), true);
check('disabled: does not ask to pay', /paga el saldo/.test(texts.disabled), false);

// 6. Wiring and privacy in index.js.
const SRC = fs.readFileSync(path.join(__dirname, '..', 'index.js'), 'utf8');
const block = SRC.slice(SRC.indexOf('async function readMetaAccountStatus'), SRC.indexOf('// ─── end Meta ad account billing watch'));
check('declared in STATIC_CRON_SCHEDULES', /runMetaAccountWatch:\s*'\*\/15 \* \* \* \*'/.test(SRC), true);
check('registered with the same expression', SRC.includes("cron.schedule('*/15 * * * *', wrapCronJob('runMetaAccountWatch'"), true);
check('posts only to Ron', [...block.matchAll(/channel: ([A-Z_]+)/g)].map(m => m[1]), ['RON_SLACK_ID']);
check('state is private', block.includes("visibility: 'private'"), true);
check('no amount is stored or logged', /balance/.test(block.replace(/fields=account_status,balance,currency/, '')) || JSON.stringify(state).includes('balance'), false);
check('token is not in the URL', /access_token=/.test(block), false);

if (failures) { console.error(`\n${failures} failure(s)`); process.exit(1); }
console.log('\nall Meta account watch checks passed');
