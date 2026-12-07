// Alert first look, parts 2 and 5: a verdict on each open agent alert, and a
// false alarm seen twice becomes a backlog row.  Run:  node test/agent-first-look.test.js
//
// lib/agentFirstLook.js is pure, so it is required directly. Recipe
// ~/automations/ops/recipes/alert-first-look.md section 4a: this file is the
// machine check for the part 2 contract. Events are synthetic (public repo);
// the shapes follow AXON's campaign_identity_block events of 2026-11-20 to 12-04.
const fs = require('fs');
const path = require('path');
const afl = require('../lib/agentFirstLook');
const ev = require('../lib/agentEvents');

let failures = 0;
function check(label, actual, expected) {
  const ok = JSON.stringify(actual) === JSON.stringify(expected);
  if (!ok) { failures++; console.error(`FAIL ${label}\n  expected: ${JSON.stringify(expected)}\n  actual:   ${JSON.stringify(actual)}`); }
  else console.log(`ok   ${label}`);
}

const NOW = new Date('2026-12-07T15:25:00Z'); // Monday 09:25 Costa Rica
const DETAIL = 'Copy de otro cliente: prompt del mensaje 1 nombra a Acmeleadership';
const red = (day, over = {}) => ({
  id: Number(day.replace(/-/g, '')), created_at: `${day}T13:00:00Z`, source: 'axon', kind: 'needs_human', severity: 'red',
  subject_key: 'campaign:c1', acked_at: null, idempotency_key: `campaign_identity_block:c1:${day}`,
  summary: 'Campaign ACME | ANA | L1 of Acme: its copy in Prosp names another client, but no sent message does; check the copy today, likely a false alarm',
  payload: { campaign_id: 'c1', failed: ['copy_identity'], details: [DETAIL], sent_copy: { checked: 17, clean: true, from: '2026-11-20', to: '2026-12-04' } },
  ...over,
});
const DAYS = ['2026-12-01', '2026-12-02', '2026-12-03', '2026-12-04', '2026-12-07'];
const history = DAYS.map((d) => red(d));

// ── 1. What is open
const ages = ev.agesBySubject(history);
const open = afl.openSubjects(history, { ages, cleared: new Set(), now: NOW });
check('1a  one problem per subject, the newest event', [open.length, open[0].evt.created_at, open[0].age.days], [1, '2026-12-07T13:00:00Z', 5]);
check('1b  the check is the key prefix plus the failed checks', open[0].check, 'campaign_identity_block/copy_identity');
check('1c  cleared by its sibling: not open', afl.openSubjects(history, { ages, cleared: new Set(['axon|campaign:c1']), now: NOW }).length, 0);
const acked = history.map((e) => ({ ...e, acked_at: '2026-12-07T14:00:00Z' }));
check('1d  acknowledged: not open', afl.openSubjects(acked, { ages: ev.agesBySubject(acked), now: NOW }).length, 0);
check('1e  older than a week: not open', afl.openSubjects([red('2026-11-20')], { ages: ev.agesBySubject([red('2026-11-20')]), now: NOW }).length, 0);
const mixed = [red('2026-12-07', { kind: 'error', severity: 'warn', subject_key: 'run:1' }), red('2026-12-07', { source: 'max' }), red('2026-12-07', { kind: 'job_done', subject_key: 'x' })];
check('1f  warn errors, Max himself and job_done are not looked at', afl.openSubjects(mixed, { ages: ev.agesBySubject(mixed), now: NOW }).length, 0);

// ── 2. One verdict a day per subject
check('2a  the day key', afl.verdictKey('axon|campaign:c1', NOW), 'axon|campaign:c1@2026-12-07');
check('2b  verdicts and contract failures both count as done', [...afl.verdictedKeys([
  { action: 'agent_verdict', output: { day_key: 'a@2026-12-07' } }, { action: 'agent_contract_failed', output: { day_key: 'b@2026-12-07' } }, { action: 'vendor_verdict', output: { key: 'c' } }])], ['a@2026-12-07', 'b@2026-12-07']);

// ── 3. THE CONTRACT
const evt = open[0].evt;
const good = { verdict: 'false_alarm', reason: 'The named client is the campaign\'s own client under an old one-word name.', evidence: [`Check: "${DETAIL}"`] };
check('3a  a quoted false alarm passes', afl.validateAgentVerdict(good, evt), { ok: true, problems: [] });
check('3b  the sent messages line counts as a quote', afl.validateAgentVerdict({ ...good, evidence: ["Sent messages: none of the 17 checked since Nov 20 carries another client's name."] }, evt).ok, true);
const bad = afl.validateAgentVerdict({ verdict: 'pause_it', reason: '', evidence: ['I paused the campaign'] }, evt);
check('3c  BROKEN ON PURPOSE: wrong verdict, no quote, no reason, a forbidden word', bad.problems, [
  'verdict "pause_it" is not one of false_alarm, still_true, cleared', 'no evidence line is a verbatim quote of the alert', 'no reason', 'evidence says "paused"; Max gives verdicts only']);
check('3d  still_true needs a next step', afl.validateAgentVerdict({ ...good, verdict: 'still_true' }, evt).problems, ['still_true without a next step']);
check('3e  never says it acknowledged', afl.validateAgentVerdict({ ...good, reason: 'I acknowledged it for Ron.' }, evt).problems, ['reason says "acknowledged"; Max gives verdicts only']);
check('3f  no evidence at all', afl.validateAgentVerdict({ ...good, evidence: [] }, evt).problems, ['no evidence line']);
check('3g  not an object', afl.validateAgentVerdict(null, evt).ok, false);
check('3h  the tool offers verdicts only', [afl.verdictTool().input_schema.properties.verdict.enum, Object.keys(afl.verdictTool().input_schema.properties)], [['false_alarm', 'still_true', 'cleared'], ['verdict', 'reason', 'evidence', 'next_step']]);
const prompt = afl.buildPrompt(open[0], { problems: ['no reason'] });
check('3i  the prompt carries the sentence, the evidence, the age and the reprompt', [prompt.includes(DETAIL), prompt.includes('none of the 17 checked'), prompt.includes('on 5 day(s) since 2026-12-01'), prompt.includes('failed the contract: no reason')], [true, true, true, true]);

// ── 4. The DM
const item = { evt, age: open[0].age, verdict: good };
const line = afl.formatVerdictLine(item);
check('4a  one line: verdict, agent, alert, age, reason, quote', line.startsWith('*False alarm* · AXON · "Campaign ACME | ANA | L1 of Acme') && line.includes('raised on 5 days since Dec 1, not acknowledged') && line.includes(`Evidence: "${DETAIL}"`), true);
const dm = afl.formatRunDm({ items: [item, { ...item, verdict: { verdict: 'still_true', reason: 'Real.', evidence: [DETAIL], next_step: 'Fix the copy in Prosp.' } }], failed: [{ evt, problems: ['no reason'] }], backlog: [{ title: 'X' }], dry: true });
check('4b  dry run DM: tagged, still true first, the failure, the would-add line', [dm.startsWith('[DRY RUN] Alert first look: 2 open agent alerts looked at. Nothing changed in the brief.'), dm.indexOf('*Still true*') < dm.indexOf('*False alarm*'), dm.includes('*No verdict*'), dm.includes('*Would add to the backlog*: X')], [true, true, true, true]);
check('4c  live DM is untagged and says added', [afl.formatRunDm({ backlog: [{ title: 'X' }], dry: false })], ['Alert first look: agent alerts.\n• *Added to the backlog*: X']);
check('4d  nothing to say: no DM', afl.formatRunDm({}), null);
check('4e  no em dash, no mention', (dm.includes('\u2014') || /<@|<!/.test(dm)), false);

// ── 5. A false alarm seen twice becomes a backlog row
const sig = afl.agentSignature('axon', 'campaign_identity_block/copy_identity');
const v = (day, verdict = 'false_alarm', over = {}) => ({ action: 'agent_verdict', status: verdict, created_at: `${day}T15:25:00Z`, output: { day_key: `k@${day}`, signature: sig, verdict, reason: 'Own client under an old name.' }, ...over });
check('5a  the first false alarm: no row', afl.repeatFalseAlarms([], [v('2026-12-07')], NOW), []);
const two = afl.repeatFalseAlarms([v('2026-12-04')], [v('2026-12-07')], NOW);
check('5b  the second within 30 days: one row with both times', [two.length, two[0].times, two[0].signature], [1, ['2026-12-04T15:25:00.000Z', '2026-12-07T15:25:00.000Z'], sig]);
check('5c  its title and summary name the agent, the check and the repo', [two[0].title, /Fix the check in ng-axon\.$/.test(two[0].summary)], ["AXON's check campaign_identity_block/copy_identity raised 2 false alarms in 30 days", true]);
check('5d  older than 30 days does not count', afl.repeatFalseAlarms([v('2026-10-30')], [v('2026-12-07')], NOW), []);
check('5e  still_true does not count, and nothing new means nothing', [afl.repeatFalseAlarms([v('2026-12-04', 'still_true')], [v('2026-12-07')], NOW).length, afl.repeatFalseAlarms([v('2026-12-04'), v('2026-12-05')], [], NOW).length], [0, 0]);
const vend = (day, subject) => ({ action: 'vendor_verdict', status: 'false_alarm', created_at: `${day}T15:10:00Z`, output: { key: `mid:${day}`, vendor: 'vercel', shape: 'deploy_failed', subject, verdict: 'false_alarm', reason: 'A preview build.' } });
const vr = afl.repeatFalseAlarms([vend('2026-12-03', 'Failed preview deployment 4512 on team NeuroGrowth')], [vend('2026-12-07', 'Failed preview deployment 4519 on team NeuroGrowth')], NOW);
check('5f  vendor: numbers folded, one signature, drop rule named', [vr.length, vr[0].signature, /drop rules in lib\/alertFirstLook\.js\.$/.test(vr[0].summary)], [1, 'vendor:vercel:deploy_failed:failed preview deployment # on team neurogrowth', true]);
check('5g  the backlog slug', require('../lib/maxBacklog').slugify('check_broken', afl.backlogTopic(sig)), 'check_broken:false-alarm:agent:axon:campaign_identity_block-copy_identity');

// ── 6. Live: the brief line carries today's verdict
const tv = afl.todaysVerdicts([{ action: 'agent_verdict', created_at: '2026-12-07T15:25:00Z', output: { key: 'axon|campaign:c1', verdict: 'false_alarm' } },
  { action: 'agent_verdict', created_at: '2026-12-04T15:25:00Z', output: { key: 'axon|campaign:c2', verdict: 'still_true' } }], NOW);
check('6a  only today counts', [...tv.entries()], [['axon|campaign:c1', 'false_alarm']]);
const brief = ev.briefCandidates([{ ...history[4], acked_at: null }], { ages, verdicts: tv, now: NOW });
check('6b  the brief line says it first', brief[0].snippet.startsWith(`${history[4].summary.slice(0, 139)}`) && brief[0].snippet.includes('(Max: likely a false alarm; raised on 5 days since Dec 1, not acknowledged; 17 sent messages checked, all clean)'), true);
check('6c  no verdicts: the brief of before', ev.briefCandidates([history[4]], { ages, now: NOW })[0].snippet.includes('Max:'), false);

// ── 7. Wiring: the cron runs and is watched; reads only
const index = fs.readFileSync(path.join(__dirname, '..', 'index.js'), 'utf8');
check('7a  scheduled every 30 minutes on weekdays', index.includes("cron.schedule('25,55 7-19 * * 1-5', wrapCronJob('runAgentFirstLook'"), true);
check('7b  in STATIC_CRON_SCHEDULES (the liveness audit watches it)', /runAgentFirstLook:\s+'25,55 7-19 \* \* 1-5'/.test(index), true);
const runner = index.slice(index.indexOf('async function runAgentFirstLook('), index.indexOf("cron.schedule('25,55 7-19"));
check('7c  the runner never writes an event or acknowledges one', [/from\('agent_events'\)[\s\S]{0,80}\.(update|insert|upsert|delete)\(/.test(runner), /acked_at:/.test(runner)], [false, false]);
check('7d  the only tool it may use is the read-only portal query', index.includes("onlyTools: portalPg ? ['query_portal_db'] : []"), true);
check('7e  backlog rows only in live', /if \(live\) \{\s*for \(const b of repeats\) \{\s*await recordBacklogItem/.test(index), true);

// ── 8. The two gaps of the first real run (2026-12-07)
// a) Brand Lift's alerts were last raised on 2026-12-01, carried no check
// sentence (before ng-axon #468), and Max called them false alarms by
// reading the client's own name in the sentence as the flagged name.
check('8a  the previous working day of a Monday is the Friday', [afl.prevWorkday(NOW), afl.prevWorkday(new Date('2026-12-08T15:00:00Z'))], ['2026-12-04', '2026-12-07']);
const old = { ...red('2026-12-01'), payload: { campaign_id: 'c2', failed: ['copy_identity'] }, subject_key: 'campaign:c2', idempotency_key: 'campaign_identity_block:c2:2026-12-01',
  summary: 'Campaign BRAND LIFT | X | L1 of Brand Lift CR - Felipe Molina sends as another client (sender or copy); pause it in Prosp today' };
const oldRows = ['2026-11-27', '2026-11-30', '2026-12-01'].map((d) => ({ ...old, id: Number(d.replace(/-/g, '')), created_at: `${d}T13:00:00Z`, idempotency_key: `campaign_identity_block:c2:${d}` }));
check('8b  a daily check not raised since before the previous working day is not open', [afl.staleDaily(oldRows[2], NOW), afl.openSubjects(oldRows, { ages: ev.agesBySubject(oldRows), now: NOW }).length], [true, 0]);
const friday = { ...red('2026-12-04'), subject_key: 'campaign:c3', idempotency_key: 'campaign_identity_block:c3:2026-12-04' };
check('8c  raised on Friday, read on Monday: still open', [afl.staleDaily(friday, NOW), afl.openSubjects([friday, { ...friday, created_at: '2026-12-03T13:00:00Z' }], { ages: ev.agesBySubject([friday, { ...friday, created_at: '2026-12-03T13:00:00Z' }]), now: NOW }).length], [false, 1]);
const inbox = { ...red('2026-12-02'), kind: 'needs_human', severity: 'warn', subject_key: 'inbox_reply:1', idempotency_key: 'inbox_unresolved:1', payload: {} };
check('8d  a one-off alert (not a daily check) stays open until acknowledged', afl.openSubjects([inbox], { ages: ev.agesBySubject([inbox]), now: NOW }).length, 1);
// b) No check sentence: false_alarm is not allowed.
check('8e  has the check sentence or not', [afl.hasCheckSentence(evt), afl.hasCheckSentence(old), afl.hasCheckSentence({ payload: { details: ['', 3] } })], [true, false, false]);
check('8f  the allowed verdicts and the tool follow it', [afl.allowedVerdicts(old), afl.verdictTool(afl.allowedVerdicts(old)).input_schema.properties.verdict.enum, afl.allowedVerdicts(evt)], [['still_true', 'cleared'], ['still_true', 'cleared'], ['false_alarm', 'still_true', 'cleared']]);
const dec7 = { verdict: 'false_alarm', reason: 'The name flagged in the alert is the campaign\'s own client, so the identity check misread it.', evidence: ['of Brand Lift CR - Felipe Molina sends as another client'] };
check('8g  the verdict of 2026-12-07 is refused now', afl.validateAgentVerdict(dec7, old).problems, ['false_alarm on an alert that does not say what its check flagged; allowed: still_true, cleared']);
check('8h  still_true with a next step passes on the same alert', afl.validateAgentVerdict({ verdict: 'still_true', reason: 'The alert does not say what was flagged.', evidence: ['sends as another client (sender or copy)'], next_step: 'Read AXON\'s report in the client thread.' }, old).ok, true);
check('8i  the prompt says which verdicts are allowed', afl.buildPrompt({ evt: old, age: null, check: 'x' }).includes('Verdicts allowed: still_true, cleared'), true);
// c) No em or en dashes in what Ron reads.
const dashed = afl.formatVerdictLine({ evt, age: open[0].age, verdict: { ...good, reason: 'Usage is up \u2014 no limit was hit \u2013 nothing to do.' } });
check('8j  the verdict line carries no em or en dash', [dashed.includes('\u2014') || dashed.includes('\u2013'), dashed.includes('Usage is up, no limit was hit, nothing to do.')], [false, true]);
check('8k  safeLine turns a dash into a comma', require('../lib/alertFirstLook').safeLine('a \u2014 b\u2013c, \u2014 d'), 'a, b, c, d');

// ── 9. Live: agent verdicts go to #ng-pm-agent (Ron, 2026-12-07)
const lines9 = afl.channelLines({ items: [item, { ...item, verdict: { verdict: 'still_true', reason: 'Real.', evidence: [DETAIL], next_step: 'Fix the copy in Prosp.' } }], backlog: [{ title: 'X' }] });
check('9a  one line per verdict, still true first, then the backlog row', [lines9.length, lines9[0].startsWith('Alert first look: *Still true* · AXON'), lines9[1].startsWith('Alert first look: *False alarm* · AXON'), lines9[2]], [3, true, true, "Alert first look: *Added to Max's backlog*: X"]);
check('9b  nothing to post, no lines', afl.channelLines({}), []);
check('9c  no mention and no em dash in a channel line', lines9.some((l) => /<@|<!/.test(l) || l.includes('\u2014')), false);
check('9d  live: lines to the agent channel, the DM only for what got no verdict', [/if \(live\) \{\s*for \(const line of agentFirstLook\.channelLines\(\{ items, backlog \}\)\) \{\s*await postToSlack\(AGENT_EVENTS_CHANNEL, line\)/.test(index), index.includes('const dm = live ? agentFirstLook.formatRunDm({ failed, dry: false }) : agentFirstLook.formatRunDm({ items, failed, backlog, dry: true });')], [true, true]);

if (failures) { console.error(`\n${failures} failure(s)`); process.exit(1); }
console.log('\nagent-first-look: all checks passed');
