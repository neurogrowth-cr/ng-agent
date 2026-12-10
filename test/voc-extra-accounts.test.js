// Rules test for the VoC reading a closer's own Fathom account.
//   Run:  node test/voc-extra-accounts.test.js
//
// Jose records on his own Fathom account since 2026-11-26, which the team key
// cannot list, so his sales calls stopped reaching marketing_voc. Only closers'
// accounts are read (a fulfillment account's "LinkedIn Flywheel Official
// Delivery" would otherwise pass as a sales call), and only their own recordings.
const fs = require('fs');
const path = require('path');

const SRC = fs.readFileSync(process.argv[2] || path.join(__dirname, '..', 'index.js'), 'utf8');
const cut = (a, b) => { const i = SRC.indexOf(a), j = SRC.indexOf(b); if (i < 0 || j < 0) { console.error('FAIL: could not extract ' + a); process.exit(1); } return SRC.slice(i, j); };
const helpers = cut('function vocParseExtraAccounts', 'async function vocFetchMeetingsWithKey');
const recId = cut('function vocMeetingRecordingId', 'function vocMeetingTranscriptText');
const { vocParseExtraAccounts, vocMergeOwnMeetings } =
  new Function(`${recId}\n${helpers}; return { vocParseExtraAccounts, vocMergeOwnMeetings };`)();

let failures = 0;
function check(label, actual, expected) {
  const ok = JSON.stringify(actual) === JSON.stringify(expected);
  if (!ok) { failures++; console.error(`FAIL ${label}\n  expected: ${JSON.stringify(expected)}\n  actual:   ${JSON.stringify(actual)}`); }
  else console.log(`ok   ${label}`);
}

const closers = ['jose.carranza@neurogrowth.io', 'ronny.duarte@neurogrowth.io'];
const raw = 'gerald.neurogrowth@gmail.com:KG, Jose.Carranza@NeuroGrowth.io : KJ ,valeria.neurogrowth@gmail.com:KV,broken,:x';
check('1a only closers are read, case and spaces ignored',
  vocParseExtraAccounts(raw, closers), [{ owner: 'jose.carranza@neurogrowth.io', key: 'KJ' }]);
check('1b unset variable reads nothing', vocParseExtraAccounts(undefined, closers), []);

const team = [{ recording_id: 1, recorded_by: { email: 'ronny.duarte@neurogrowth.io' } }];
const mine = [
  { recording_id: 2, recorded_by: { email: 'jose.carranza@neurogrowth.io' } },
  { recording_id: 1, recorded_by: { email: 'jose.carranza@neurogrowth.io' } },
  { recording_id: 3, recorded_by: { email: 'someone.else@client.com' } },
  { url: 'https://fathom.video/calls/4', recorded_by: 'Jose.Carranza@neurogrowth.io' },
];
check('2a own recordings join the team listing once; shared ones are dropped',
  vocMergeOwnMeetings(team.slice(), mine, 'jose.carranza@neurogrowth.io').map((m) => String(m.recording_id || m.url)),
  ['1', '2', 'https://fathom.video/calls/4']);
check('2b nothing from the account leaves the team listing as it was',
  vocMergeOwnMeetings(team.slice(), [], 'jose.carranza@neurogrowth.io').length, 1);

if (failures) { console.error(`\n${failures} check(s) failed.`); process.exit(1); }
console.log('\nAll voc-extra-accounts checks passed.');
