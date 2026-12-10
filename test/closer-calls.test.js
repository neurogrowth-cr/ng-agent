// A closer's calls, one by one.  Run:  node test/closer-calls.test.js
//
// The SQL itself is checked against the portal by hand when it changes: its
// row count per closer and month must equal closer_month_scorecard's
// calls_assigned (2026-12-09: 244 of 244 over 10 closer-months).
const cc = require('../lib/closerCalls');

let failures = 0;
function check(label, actual, expected) {
  const ok = JSON.stringify(actual) === JSON.stringify(expected);
  if (!ok) { failures++; console.error(`FAIL ${label}\n  expected: ${JSON.stringify(expected)}\n  actual:   ${JSON.stringify(actual)}`); }
  else console.log(`ok   ${label}`);
}

const row = (over) => ({
  closer_id: 'closer.one@example.com', scheduled_start: '2026-09-07T16:00:00Z', full_name: 'Ana Prueba', email: 'ana@example.com',
  company: 'Ejemplo S.A.', outcome: null, payment_status: null, next_action_date: null, cancelled_no_show: false, ...over,
});

check('no outcome is pending', cc.callResult(row({})), 'pending: no outcome logged');
check('cancelled with no outcome is a no-show', cc.callResult(row({ cancelled_no_show: true })), 'no-show (cancelled)');
check('no_show', cc.callResult(row({ outcome: 'no_show' })), 'no-show');
check('won counts as showed', cc.callResult(row({ outcome: 'won' })), 'showed, won');
check('follow_up counts as showed', cc.callResult(row({ outcome: 'follow_up' })), 'showed, follow-up');
check('an outcome the scorecard does not know stays pending', cc.callResult(row({ outcome: 'weird' })), 'pending (weird)');

check('the hour is Costa Rica time', cc.crDateTime('2026-09-07T16:00:00Z'), 'Sep 7, 10:00 AM');
check('a late UTC hour stays on the Costa Rica day', cc.crDateTime('2026-10-01T03:30:00Z'), 'Sep 30, 9:30 PM');
check('a bad date does not throw', cc.crDateTime('nope'), 'no date');

const rows = [
  row({}),
  row({ scheduled_start: '2026-09-09T20:00:00Z', full_name: 'Luis Muestra', email: 'luis@example.com', company: null, outcome: 'follow_up', next_action_date: '2026-09-20' }),
  row({ closer_id: 'closer.two@example.com', full_name: 'Marta Demo', email: null, outcome: 'won', payment_status: 'deposit_paid' }),
];

check('matches a closer by part of the email', cc.matchCloser(rows, 'ONE').length, 2);
check('no closer named returns every row', cc.matchCloser(rows, '').length, 3);

const one = cc.formatCloserCalls(rows, '2026-09', 'one');
check('the count line equals the rows listed', /closer\.one@example\.com: 2 calls/.test(one), true);
check('one numbered line per call', one.split('\n').filter(l => /^\d+\. /.test(l)).length, 2);
check('a call reads date, who, result, then the extras',
  one.split('\n').find(l => l.startsWith('2. ')),
  '2. Sep 9, 2:00 PM | Luis Muestra | showed, follow-up | luis@example.com | next action: 2026-09-20');
check('the other closer is not in it', one.includes('closer.two'), false);
check('it says the count matches the scorecard', /count equals calls_assigned/.test(one), true);

const all = cc.formatCloserCalls(rows, '2026-09', undefined);
check('with no closer named, each closer has a block', (all.match(/calls?$/gm) || []).length, 2);
check('one call is singular', /closer\.two@example\.com: 1 call$/m.test(all), true);
check('payment status shows as a status', /payment: deposit_paid/.test(all), true);

check('an unknown closer lists who has calls', cc.formatCloserCalls(rows, '2026-09', 'nadie'),
  'No closer matching "nadie" in 2026-09. Closers with calls: closer.one@example.com, closer.two@example.com');
check('a month with nothing says so', cc.formatCloserCalls([], '2026-01', 'one'), 'No calls in 2026-01.');

const many = Array.from({ length: cc.MAX_ROWS + 5 }, (_, i) => row({ full_name: `P ${i}` }));
const capped = cc.formatCloserCalls(many, '2026-09', undefined);
check('a long list is capped', capped.split('\n').filter(l => /^\d+\. /.test(l)).length, cc.MAX_ROWS);
check('and says how many were left out', /\(5 more not shown/.test(capped), true);

check('the SQL filters by the Costa Rica month', /AT TIME ZONE 'America\/Costa_Rica'\), 'YYYY-MM'\) = \$1/.test(cc.CLOSER_CALLS_SQL), true);
check('the SQL reads no amounts', /closed_revenue|proposed_value/.test(cc.CLOSER_CALLS_SQL), false);
check('the SQL folds closer aliases', /revops_closer_aliases/.test(cc.CLOSER_CALLS_SQL), true);

if (failures) { console.error(`\n${failures} failure(s)`); process.exit(1); }
console.log('\nall closer-calls checks passed');
