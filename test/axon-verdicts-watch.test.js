// Rules test for the campaign verdicts liveness check.  Run:  node test/axon-verdicts-watch.test.js
//
// AXON's campaign_verdicts cron (45 7 * * 1-5 Costa Rica) stamps
// axon.engine_heartbeat id 'cron:campaign_verdicts' after a good run.
// lib/axonHealth.js decides, from that one timestamp, when today's run is
// missing: Monday to Friday, no beat since midnight by 08:15 Costa Rica.
// One alert per day, a recovery when a newer beat appears, quiet on weekends.
const ax = require('../lib/axonHealth');

let failures = 0;
function check(label, actual, expected) {
  const ok = JSON.stringify(actual) === JSON.stringify(expected);
  if (!ok) { failures++; console.error(`FAIL ${label}\n  expected: ${JSON.stringify(expected)}\n  actual:   ${JSON.stringify(actual)}`); }
  else console.log(`ok   ${label}`);
}

// Costa Rica is UTC-6 all year. December 2026: Mon 14, Fri 18, Sat 19, Sun 20, Mon 21.
const cr = (day, hhmm) => new Date(`2026-12-${String(day).padStart(2, '0')}T${hhmm}:00-06:00`).getTime();
const row = (ms) => [{ beat_at: new Date(ms).toISOString() }];
const at = (now, beatMs) => ax.classifyCampaignVerdicts({ data: beatMs == null ? [] : row(beatMs), now });

// ── 1. the id is a contract with ng-axon index.js (beatCronRun('campaign_verdicts'))
check('1a  beat id', ax.VERDICTS_BEAT_ID, 'cron:campaign_verdicts');
check('1b  deadline is 08:15', ax.VERDICTS_DEADLINE_MIN, 8 * 60 + 15);

// ── 2. classify on a weekday
const friBeat = cr(11, '07:46');
check('2a  today beat at 07:46, 08:20: ok', at(cr(14, '08:20'), cr(14, '07:46')).kind, 'ok');
check('2b  08:14 with no beat today: quiet', at(cr(14, '08:14'), friBeat).kind, 'quiet');
check('2c  08:15 with no beat today: stale', at(cr(14, '08:15'), friBeat).kind, 'stale');
check('2d  07:00 before the run: quiet', at(cr(14, '07:00'), friBeat).kind, 'quiet');
check('2e  a late run at 08:40 counts for today', at(cr(14, '09:00'), cr(14, '08:40')).kind, 'ok');
check('2f  a beat at 23:59 yesterday does not count for today', at(cr(15, '08:20'), cr(14, '23:59')).kind, 'stale');
check('2g  a beat at 00:01 today counts', at(cr(15, '08:20'), cr(15, '00:01')).kind, 'ok');
check('2h  no row at all on a weekday after 08:15: stale', at(cr(14, '10:00'), null).kind, 'stale');
check('2i  read error is blind', ax.classifyCampaignVerdicts({ error: { message: 'upstream request timeout' }, now: cr(14, '10:00') }).kind, 'blind');
check('2j  throw is blind', ax.classifyCampaignVerdicts({ thrown: new Error('fetch failed'), now: cr(14, '10:00') }).kind, 'blind');
check('2k  unreadable timestamp counts as no run', ax.classifyCampaignVerdicts({ data: [{ beat_at: 'not a date' }], now: cr(14, '10:00') }).beatAt, null);
check('2l  23:59 Friday with Friday beat: ok', at(cr(18, '23:59'), cr(18, '07:46')).kind, 'ok');
check('2m  the day is the Costa Rica day (22:00 CR is the next UTC day)', at(cr(14, '22:00'), cr(14, '07:46')).day, '2026-12-14');

// ── 3. weekends never count
check('3a  Saturday 10:00, last beat Friday: quiet', at(cr(19, '10:00'), cr(18, '07:46')).kind, 'quiet');
check('3b  Sunday 20:00: quiet', at(cr(20, '20:00'), cr(18, '07:46')).kind, 'quiet');
check('3c  Monday 08:20 with Friday beat: stale', at(cr(21, '08:20'), cr(18, '07:46')).kind, 'stale');
check('3d  Monday 08:20 with Monday beat: ok', at(cr(21, '08:20'), cr(21, '07:46')).kind, 'ok');

// ── 4. one alert per day, recovery clears it
function run(polls, start = { alertedKey: null }) {
  let state = start;
  const out = [];
  const events = [];
  for (const [now, beat] of polls) {
    const step = ax.stepVerdictsWatch(state, at(now, beat));
    state = step.state;
    out.push(step.posts);
    events.push(step.event);
  }
  return { state, out, events };
}
const F = cr(11, '07:46');
const outage = run([
  [cr(14, '08:00'), F], [cr(14, '08:10'), F],              // before the deadline: silent
  [cr(14, '08:20'), F],                                    // alert
  [cr(14, '08:30'), F], [cr(14, '12:00'), F], [cr(14, '23:50'), F], // same day: silent
  [cr(15, '07:00'), F],                                    // next day, before the deadline: silent
  [cr(15, '08:20'), F],                                    // next weekday, still dead: alert again
  [cr(15, '09:00'), F],                                    // silent
  [cr(15, '11:10'), cr(15, '11:02')],                      // a run (redeploy fixed it): recovery
  [cr(15, '11:20'), cr(15, '11:02')],                      // back to normal: silent
  [cr(16, '08:20'), cr(16, '07:46')],                      // normal day: silent
]);
check('4a  posts per poll', outage.out.map((p) => p.length), [0, 0, 1, 0, 0, 0, 0, 1, 0, 1, 0, 0]);
check('4b  alert event carries day and last beat', outage.events[2], { action: 'stale_alert', beat_key: `2026-12-14|${new Date(F).toISOString()}` });
check('4c  second day alert key', outage.events[7], { action: 'stale_alert', beat_key: `2026-12-15|${new Date(F).toISOString()}` });
check('4d  recovery event', outage.events[9], { action: 'recovered', beat_key: new Date(cr(15, '11:02')).toISOString() });
check('4e  state is clean after recovery', outage.state, { alertedKey: null });

// A Friday outage stays silent all weekend and is said again on Monday.
const weekend = run([
  [cr(18, '08:20'), cr(17, '07:46')],                      // Friday alert
  [cr(19, '10:00'), cr(17, '07:46')], [cr(20, '10:00'), cr(17, '07:46')], // weekend: silent
  [cr(21, '08:20'), cr(17, '07:46')],                      // Monday: alert again
]);
check('4f  Friday, weekend, Monday', weekend.out.map((p) => p.length), [1, 0, 0, 1]);

// A recovery can be seen on a weekend or before the deadline.
const lateRecovery = run([[cr(19, '09:00'), cr(19, '08:55')]], { alertedKey: `2026-12-18|${new Date(cr(17, '07:46')).toISOString()}` });
check('4g  recovery on Saturday', lateRecovery.out[0].length, 1);

// Blind polls decide nothing and keep the state.
const kept = ax.stepVerdictsWatch({ alertedKey: 'k|x' }, { kind: 'blind', reason: 'x' });
check('4h  blind keeps state, posts nothing', [kept.state, kept.posts, kept.event], [{ alertedKey: 'k|x' }, [], null]);

// No row ever: the alert says so, and the first beat recovers.
const never = run([[cr(14, '08:20'), null], [cr(14, '09:00'), cr(14, '08:58')]]);
check('4i  never beaten: alert then recovery', never.out.map((p) => p.length), [1, 1]);
check('4j  never key', never.events[0].beat_key, '2026-12-14|never');

// ── 5. a redeploy restores the alert from agent_activity and stays silent
const restored = ax.restoreInboxWatchState([{ action: 'stale_alert', metadata: { beat_key: `2026-12-14|${new Date(F).toISOString()}` } }]);
check('5a  restored key', restored.alertedKey, `2026-12-14|${new Date(F).toISOString()}`);
check('5b  same day after redeploy: silent', ax.stepVerdictsWatch(restored, at(cr(14, '10:00'), F)).posts.length, 0);
check('5c  after a recovery row: clean', ax.restoreInboxWatchState([{ action: 'recovered', metadata: { beat_key: 'x' } }]).alertedKey, null);

// ── 6. texts: Spanish, no em dash, the facts that matter
const alert = ax.verdictsAlertText(at(cr(14, '08:20'), F));
check('6a  alert names the last run', alert.includes('11 dic a las 07:46'), true);
check('6b  alert names the flag and the service', [alert.includes('AXON_CAMPAIGN_VERDICTS'), alert.includes('ng-fulfillment-AXON')], [true, true]);
check('6c  alert has no em dash', alert.includes('—'), false);
check('6d  never-beaten alert', ax.verdictsAlertText(at(cr(14, '08:20'), null)).includes('nunca ha registrado'), true);
const rec = ax.verdictsRecoveryText(at(cr(15, '11:10'), cr(15, '11:02')));
check('6e  recovery names the run', rec.includes('15 dic a las 11:02'), true);
check('6f  recovery has no em dash', rec.includes('—'), false);

if (failures) { console.error(`\n${failures} failure(s)`); process.exit(1); }
console.log('\nall campaign verdicts watch checks pass');
