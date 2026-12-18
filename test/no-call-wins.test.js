// Sales closed without a call, credited to their closer.  Run:  node test/no-call-wins.test.js
//
// Mirrors the dash test src/lib/revops-no-call-wins.test.ts (dash #775), so
// closer_monthly_scorecard and the page /admin/closer-scorecard agree.
const nc = require('../lib/noCallWins');

let failures = 0;
function check(label, actual, expected) {
  const ok = JSON.stringify(actual) === JSON.stringify(expected);
  if (!ok) { failures++; console.error(`FAIL ${label}\n  expected: ${JSON.stringify(expected)}\n  actual:   ${JSON.stringify(actual)}`); }
  else console.log(`ok   ${label}`);
}

// Same shape as index.js buildCloserAliasMap: alias -> canonical.
const aliases = { 'closer.two@gmail.example': 'closer.two@example.com' };

// 1. The split
const month = {
  month: '2026-12', outcomes: 3, won: 2, revenue: '7500.00',
  details: [
    { ghl_ref: 'opp:a', outcome: 'won', revenue: 5000, closer_id: ' Closer.One@Example.com ' },
    { ghl_ref: 'opp:b', outcome: 'won', revenue: '2500.00', closer_id: null },
    { ghl_ref: 'opp:c', outcome: 'follow_up', revenue: null, closer_id: 'closer.one@example.com' },
  ],
};
const split = nc.splitNoCallWins(month, aliases);
check('1a a won sale with a closer goes to that closer', split.byCloser, { 'closer.one@example.com': { won: 1, revenue: 5000 } });
check('1b the rest stays unattributed, recomputed', split.unattributed, { outcomes: 2, won: 1, revenue: 2500 });

const merged = nc.splitNoCallWins({ details: [
  { outcome: 'won', revenue: 3000, closer_id: 'closer.two@gmail.example' },
  { outcome: 'WON', revenue: '1000', closer_id: 'closer.two@example.com' },
] }, aliases);
check('1c an alias merges into the canonical closer', merged.byCloser, { 'closer.two@example.com': { won: 2, revenue: 4000 } });
check('1d nothing left means zero unattributed', merged.unattributed, { outcomes: 0, won: 0, revenue: 0 });

check('1e no unattributed row means nothing to split', nc.splitNoCallWins(null, aliases), { byCloser: {}, unattributed: null });
check('1f details as a JSON string still split',
  nc.splitNoCallWins({ details: JSON.stringify([{ outcome: 'won', revenue: 100, closer_id: 'a@example.com' }]) }, {}).byCloser,
  { 'a@example.com': { won: 1, revenue: 100 } });
check('1g a blank closer stays unattributed',
  nc.splitNoCallWins({ details: [{ outcome: 'won', revenue: 100, closer_id: '  ' }] }, {}).unattributed,
  { outcomes: 1, won: 1, revenue: 100 });
check('1h a missing details list is not a throw',
  nc.splitNoCallWins({ outcomes: 0 }, {}), { byCloser: {}, unattributed: { outcomes: 0, won: 0, revenue: 0 } });

// 2. Rows
const viewRows = [
  { closer_id: 'closer.one@example.com', calls_assigned: 13, won: 1, revenue: '5000.00', show_rate_pct: '66.7', close_rate_on_shows_pct: '16.7' },
  { closer_id: 'closer.three@example.com', calls_assigned: 4, won: 0, revenue: '0.00', show_rate_pct: '50.0', close_rate_on_shows_pct: '0.0' },
];
const byCloser = { 'closer.one@example.com': { won: 2, revenue: 7000 }, 'closer.four@example.com': { won: 1, revenue: 2000 } };
const rows = nc.withNoCallWins(viewRows, byCloser, '2026-12');
check('2a every view row keeps its place', rows.slice(0, 2).map(r => r.closer_id), ['closer.one@example.com', 'closer.three@example.com']);
check('2b a credited closer gets the no-call numbers', [rows[0].won_without_call, rows[0].revenue_without_call], [2, 7000]);
check('2c show and close rates are untouched', [rows[0].won, rows[0].show_rate_pct, rows[0].close_rate_on_shows_pct], [1, '66.7', '16.7']);
check('2d a closer with no credit gets zeros', [rows[1].won_without_call, rows[1].revenue_without_call], [0, 0]);
check('2e a closer with only no-call sales gets an empty row last',
  [rows[2].closer_id, rows[2].calls_assigned, rows[2].won, rows[2].show_rate_pct, rows[2].won_without_call], ['closer.four@example.com', 0, 0, null, 1]);
check('2f the input rows are not changed', viewRows[0].won_without_call, undefined);
check('2g the empty row has the view columns', Object.keys(nc.emptyScorecardRow('x@example.com', '2026-12')).length, 20);

// 3. Labels, as the page words them
check('3a Won adds the no-call count', nc.wonLabel(rows[0]), '1 (+2 no call)');
check('3b Won without no-call sales is the plain count', nc.wonLabel(rows[1]), '0');
check('3c revenue is closed: calls plus no-call sales', nc.revenueLabel(rows[0]), '$12,000 closed ($5,000 from calls, $7,000 without a call)');
check('3d revenue without no-call sales is the plain figure', nc.revenueLabel({ revenue: '4500.50', won_without_call: 0, revenue_without_call: 0 }), '$4,500.5');
check('3e the note says how many and for how much', nc.noCallNote(rows[2]),
  '• Includes 1 sale closed without a scheduled call, worth $2,000: counted in Won and revenue, not in the show or close rate.');
check('3f no note without no-call sales', nc.noCallNote(rows[1]), '');
check('3g unattributed line from what is left', nc.unattributedLine(split.unattributed, '2026-12'),
  'Unattributed outcomes in 2026-12 (no scheduled call and no closer named, so credited to nobody): 2 outcomes, 1 won, $2,500.');
check('3h nothing left means no unattributed line', nc.unattributedLine(merged.unattributed, '2026-12'), '');
check('3i no row means no unattributed line', nc.unattributedLine(null, '2026-12'), '');

// 4. No em dash in anything Max shows (Ron, 2026-09-13)
const shown = [nc.wonLabel(rows[0]), nc.revenueLabel(rows[0]), nc.noCallNote(rows[2]), nc.unattributedLine(split.unattributed, '2026-12')].join(' ');
check('4a no em dash', shown.includes('—'), false);

if (failures) { console.error(`\n${failures} check(s) failed.`); process.exit(1); }
console.log('\nAll no-call-wins checks passed.');
