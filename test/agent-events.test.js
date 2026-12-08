// Rules test for the agent event bus (Max side).  Run:  node test/agent-events.test.js
// lib/agentEvents.js is pure. Events below are synthetic (public repo).
const fs = require('fs');
const path = require('path');
const ev = require('../lib/agentEvents');

let failures = 0;
function check(label, actual, expected) {
  const ok = JSON.stringify(actual) === JSON.stringify(expected);
  if (!ok) { failures++; console.error(`FAIL ${label}\n  expected: ${JSON.stringify(expected)}\n  actual:   ${JSON.stringify(actual)}`); }
  else console.log(`ok   ${label}`);
}

const NOW = new Date('2026-11-09T16:00:00Z'); // Mon 10:00 CR
const mk = (id, over = {}) => ({ id, created_at: new Date(NOW.getTime() - (100 - id) * 1000).toISOString(),
  source: 'axon', kind: 'error', severity: 'warn', subject_key: 'run:abc', summary: 'Factory run failed', payload: {}, ...over });

// ── 1. buildEvent: the contract the emitters share
const good = ev.buildEvent('axon', { kind: 'needs_human', severity: 'warn', summary: '  Launch QA failed\n on Acme  ', idempotencyKey: 'launch_qa:1:2026-11-09', subjectKey: 'campaign:1' });
check('1a  valid event builds', !!good.row, true);
check('1b  summary whitespace folded', good.row.summary, 'Launch QA failed on Acme');
check('1c  defaults audience ron', good.row.audience, 'ron');
check('1d  unknown source', ev.buildEvent('hubspot', { kind: 'error', summary: 'x', idempotencyKey: 'k' }).error, 'unknown source hubspot');
check('1e  unknown kind', ev.buildEvent('axon', { kind: 'heartbeat', summary: 'x', idempotencyKey: 'k' }).error, 'unknown kind heartbeat');
check('1f  missing idempotency key', ev.buildEvent('axon', { kind: 'error', summary: 'x' }).error, 'idempotencyKey is required (1-200 chars)');
check('1g  empty summary', ev.buildEvent('axon', { kind: 'error', summary: '   ', idempotencyKey: 'k' }).error, 'summary is required');
check('1h  payload over 4 KB refused', ev.buildEvent('axon', { kind: 'error', summary: 'x', idempotencyKey: 'k', payload: { t: 'a'.repeat(5000) } }).error, 'payload over 4096 bytes');
check('1i  long summary clipped to 300', ev.buildEvent('axon', { kind: 'error', summary: 'b'.repeat(400), idempotencyKey: 'k' }).row.summary.length, 300);
check('1j  array payload becomes {}', ev.buildEvent('axon', { kind: 'error', summary: 'x', idempotencyKey: 'k', payload: [1] }).row.payload, {});

// ── 2. routeEvent
const r = (o, ctx) => ev.routeEvent(mk(1, o), { now: NOW, ...ctx }).route;
check('2a  warn error posts', r({}), 'post_error');
check('2b  red error DMs Ron', r({ severity: 'red' }), 'dm_ron');
check('2c  needs_human warn goes to the brief', r({ kind: 'needs_human' }), 'clarity');
check('2d  needs_human red DMs Ron', r({ kind: 'needs_human', severity: 'red' }), 'dm_ron');
check('2e  job_done is stored, never posted', r({ kind: 'job_done' }), 'store');
check('2f  handoff off the allowlist is dropped', r({ kind: 'handoff', payload: { handler: 'stop_campaign' } }), 'drop');
check('2g  malformed source dropped', r({ source: 'evil' }), 'drop');
check('2h  same error within 6 h collapses', r({}, { recentErrorPosts: new Map([['axon|run:abc', NOW.getTime() - 3600 * 1000]]) }), 'collapsed');
check('2i  same error after 6 h posts again', r({}, { recentErrorPosts: new Map([['axon|run:abc', NOW.getTime() - 7 * 3600 * 1000]]) }), 'post_error');
check('2j  over the daily budget', r({}, { usedToday: new Map([['axon', 20]]) }), 'over_budget');
check('2k  job_done ignores the budget', r({ kind: 'job_done' }, { usedToday: new Map([['axon', 99]]) }), 'store');

// ── 3. planBatch: collapse and budget inside one poll
const batch = ev.planBatch([mk(3), mk(2), mk(4, { subject_key: 'run:other' })], { now: NOW });
check('3a  oldest first', batch.map(b => b.id), [2, 3, 4]);
check('3b  second error on same key collapses', batch.map(b => b.route), ['post_error', 'collapsed', 'post_error']);
const many = Array.from({ length: 22 }, (_, i) => mk(i + 1, { kind: 'needs_human', subject_key: `c:${i}` }));
const planned = ev.planBatch(many, { now: NOW });
check('3c  budget caps at 20 per source', planned.filter(p => p.route === 'clarity').length, 20);
check('3d  the rest are over budget', planned.filter(p => p.route === 'over_budget').length, 2);

// ── 4. digest and helpers
check('4a  quiet day, no digest', ev.formatShadowDigest([]), null);
const digest = ev.formatShadowDigest([
  { route: 'post_error', source: 'axon', kind: 'error', summary: 'Factory run failed for Acme' },
  { route: 'clarity', source: 'axon', kind: 'needs_human', summary: 'Launch QA failed for Beta' },
], { day: '2026-11-09' });
check('4b  digest names both routes', /would post to #ng-pm-agent/.test(digest) && /morning brief/.test(digest), true);
check('4c  digest has no em dash', digest.includes('\u2014'), false);
check('4d  stale backlog over 15 min', ev.staleBacklog(new Date(NOW.getTime() - 20 * 60000), NOW), 20);
check('4e  fresh backlog is fine', ev.staleBacklog(new Date(NOW.getTime() - 5 * 60000), NOW), null);
check('4f  mode defaults off', ev.eventsMode({}), 'off');
check('4g  unknown mode is off', ev.eventsMode({ AGENT_EVENTS_MODE: 'yes' }), 'off');
check('4h  shadow mode', ev.eventsMode({ AGENT_EVENTS_MODE: 'Shadow' }), 'shadow');
check('4i  CR day boundary', ev.crDay('2026-11-09T05:59:00Z'), '2026-11-08');
check('4j  live text', ev.formatLive(mk(1)), '⚠️ *AXON error*: Factory run failed\n_run:abc_');

// ── 5. the migration and the lib agree on the enums
const sql = fs.readFileSync(path.join(__dirname, '..', 'migrations', '026_agent_events.sql'), 'utf8');
const enumIn = (name) => (sql.match(new RegExp(`${name}\\s+IN \\(([^)]*)\\)`)) || [])[1].split(',').map(s => s.trim().replace(/'/g, ''));
check('5a  sources match', enumIn('source'), ev.SOURCES);
check('5b  kinds match', enumIn('kind'), ev.KINDS);
check('5c  severities match', enumIn('severity'), ev.SEVERITIES);
check('5d  audiences match', enumIn('audience'), ev.AUDIENCES);
check('5e  payload cap matches', sql.includes(`<= ${ev.PAYLOAD_MAX_BYTES}`), true);

// ── 6. Clarity Brief items (phase 2)
const ev6 = (id, over = {}) => ({ id, created_at: new Date(NOW.getTime() - id * 3600e3).toISOString(), source: 'axon', kind: 'needs_human',
  subject_key: `campaign:${id}`, summary: `Launch QA failed for Client ${id}`, acked_at: null, ...over });
const url = (s) => `https://slack.com/app_redirect?channel=${s}`;
const one = ev.briefCandidates([ev6(5)], { channelUrl: url, now: NOW });
check('6a  one event, one item', one.length, 1);
check('6b  item shape', [one[0].source, one[0].actor, one[0].tier, one[0].dedupeKey, one[0].url], ['agents', 'axon', 2, 'agents:axon:5', 'https://slack.com/app_redirect?channel=axon']);
check('6c  single title names it', one[0].title, 'AXON: Launch QA failed for Client 5');
check('6d  never sent to the classifier', one[0].needsClassification, undefined);
const grouped = ev.briefCandidates([ev6(1), ev6(2), ev6(3), ev6(4), ev6(9, { subject_key: 'campaign:1' })], { channelUrl: url, now: NOW });
check('6e  many events, still one item per agent', grouped.length, 1);
check('6f  repeat subject counted once', grouped[0].title, 'AXON: 4 things need a human');
check('6g  newest id in the key', grouped[0].dedupeKey, 'agents:axon:9');
check('6h  snippet caps at 3 and counts the rest', /and 1 more$/.test(grouped[0].snippet), true);
const mixed = ev.briefCandidates([ev6(1), ev6(2, { source: 'revi' })], { channelUrl: url, now: NOW });
check('6i  one item per agent', mixed.map(m => m.actor).sort(), ['axon', 'revi']);
check('6j  acked, errors and old events skipped', ev.briefCandidates([ev6(1, { acked_at: NOW.toISOString() }), ev6(2, { kind: 'error' }), ev6(200)], { now: NOW }).length, 0);
check('6k  parse key', ev.parseBriefKey('agents:axon:42'), { source: 'axon', maxId: 42, errors: false });
check('6l  foreign key ignored', [ev.parseBriefKey('max:dm:1'), ev.parseBriefKey('agents:hubspot:1')], [null, null]);
check('6m  ✅, done and ❌ acknowledge, ⏭ does not', ['accepted', 'done', 'dismissed', 'snoozed'].map(ev.acksEvents), [true, true, true, false]);
const cb = require('../lib/clarityBrief');
check('6n  brief lists agents as a source', cb.SOURCES.includes('agents'), true);
const reply = cb.formatItemReply({ ...grouped[0], whyRon: grouped[0].whyRon, action: grouped[0].action }, 1);
check('6o  brief reply passes the contract', cb.validateClarityBrief({ parent: cb.formatParent({ date: NOW, items: [grouped[0]], scanned: cb.scannedLine({}) }), replies: [reply] }).ok, true);

// ── 7. Red events DM Ron once per subject a week (Ron, 2026-11-25)
const red = (id, over = {}) => mk(id, { kind: 'needs_human', severity: 'red', subject_key: 'campaign:9', ...over });
const day = 24 * 3600 * 1000;
check('7a  first red DMs Ron', r({ kind: 'needs_human', severity: 'red', subject_key: 'campaign:9' }), 'dm_ron');
check('7b  repeat red within a week goes to the brief', ev.routeEvent(red(1), { now: NOW, recentRedDms: new Map([['axon|campaign:9', NOW.getTime() - 2 * day]]) }).route, 'clarity');
check('7c  after a week it DMs again', ev.routeEvent(red(1), { now: NOW, recentRedDms: new Map([['axon|campaign:9', NOW.getTime() - 8 * day]]) }).route, 'dm_ron');
check('7d  another campaign still DMs', ev.routeEvent(red(1, { subject_key: 'campaign:10' }), { now: NOW, recentRedDms: new Map([['axon|campaign:9', NOW.getTime()]]) }).route, 'dm_ron');
check('7e  repeat red error collapses', ev.routeEvent(red(1, { kind: 'error' }), { now: NOW, recentRedDms: new Map([['axon|campaign:9', NOW.getTime()]]) }).route, 'collapsed');
const day3 = ev.planBatch([red(1), red(2), red(3, { subject_key: 'campaign:10' }), red(4, { subject_key: 'campaign:10' })], { now: NOW });
check('7f  same batch: one DM per campaign, rest to the brief', day3.map(d => d.route), ['dm_ron', 'clarity', 'dm_ron', 'clarity']);

// ── 8. How long a problem has been open (Ron, 2026-12-05). One campaign was
// raised on 10 working days and every alert looked new; nobody acknowledged it.
const at = (iso, over = {}) => ({ source: 'axon', kind: 'needs_human', severity: 'red', subject_key: 'campaign:9', created_at: iso, acked_at: null, ...over });
const TEN = ['2026-11-20', '2026-11-23', '2026-11-24', '2026-11-25', '2026-11-26', '2026-11-27', '2026-11-30', '2026-12-01', '2026-12-02', '2026-12-03'].map(d => at(`${d}T13:00:00Z`));
const age10 = ev.subjectAge(TEN);
check('8a  ten days raised, first seen Nov 20', [age10.days, age10.firstSeen, age10.events], [10, '2026-11-20T13:00:00.000Z', 10]);
check('8b  the phrase', ev.agePhrase(age10), 'raised on 10 days since Nov 20, not acknowledged');
check('8c  first day says nothing', ev.agePhrase(ev.subjectAge([TEN[0]])), null);
check('8d  two alerts on one day are one day', ev.subjectAge([at('2026-11-20T13:00:00Z'), at('2026-11-20T19:00:00Z')]).days, 1);
check('8e  the CR day decides, not the UTC day', ev.subjectAge([at('2026-11-20T13:00:00Z'), at('2026-11-21T03:00:00Z')]).days, 1);
const acked = [...TEN.slice(0, 6).map(e => ({ ...e, acked_at: '2026-11-28T15:00:00Z' })), ...TEN.slice(6)];
check('8f  an acknowledgement starts the count again', [ev.subjectAge(acked).days, ev.agePhrase(ev.subjectAge(acked))], [4, 'raised on 4 days since Nov 30, not acknowledged']);
check('8g  everything acknowledged: nothing open', ev.subjectAge(TEN.map(e => ({ ...e, acked_at: '2026-12-04T15:00:00Z' }))), null);
const back = ev.subjectAge([...TEN.slice(0, 8), at('2026-12-20T13:00:00Z'), at('2026-12-21T13:00:00Z')]);
check('8g2 it cleared and came back weeks later: a new problem', [back.days, back.firstSeen], [2, '2026-12-20T13:00:00.000Z']);
check('8g3 a long weekend does not reset it', ev.subjectAge([at('2026-11-26T13:00:00Z'), at('2026-12-01T13:00:00Z')]).days, 2);
check('8h  no rows, a broken date, no age', [ev.subjectAge([]), ev.subjectAge([at('not a date')]), ev.agePhrase(null), ev.agePhrase({ days: 3, firstSeen: 'x' })], [null, null, null, null]);
const ages = ev.agesBySubject([...TEN, at('2026-12-03T13:00:00Z', { subject_key: 'campaign:10' }), at('2026-12-03T13:00:00Z', { kind: 'job_done', subject_key: 'run:1' }), at('2026-12-03T13:00:00Z', { source: 'evil' })]);
check('8i  ages keyed by source and subject, job_done and unknown sources out', [...ages.keys()].sort(), ['axon|campaign:10', 'axon|campaign:9']);
const DEC3 = new Date('2026-12-03T13:05:00Z');
const live = ev.formatLive({ ...TEN[9], summary: 'Campaign X sends as another client' }, age10);
check('8j  the DM carries the age', live, '🔴 *AXON needs a human*: Campaign X sends as another client\n_campaign:9_\nRaised on 10 days since Nov 20, not acknowledged.');
check('8k  no age, the text of before', ev.formatLive(mk(1)), '⚠️ *AXON error*: Factory run failed\n_run:abc_');
check('8l  the age line passes its contract', /\nRaised on \d+ days since [A-Z][a-z]{2} \d{1,2}, not acknowledged\.$/.test(live) && !/NaN|undefined|Invalid Date|on [01] days/.test(live), true);
// A red problem nobody acknowledged reaches Ron again after 3 days, not 7.
const dm = (daysAgo) => new Map([['axon|campaign:9', DEC3.getTime() - daysAgo * day]]);
const route8 = (ctx) => ev.routeEvent({ ...TEN[9], id: 99 }, { now: DEC3, ...ctx });
check('8m  open and DMed 2 days ago: the brief', route8({ recentRedDms: dm(2), subjectAges: ages }).route, 'clarity');
check('8n  open and DMed 4 days ago: DM again', [route8({ recentRedDms: dm(4), subjectAges: ages }).route, route8({ recentRedDms: dm(4), subjectAges: ages }).reason], ['dm_ron', 'red, still open 3 days after the last DM']);
check('8o  age not readable: the week stands', route8({ recentRedDms: dm(4) }).route, 'clarity');
const ackedAges = ev.agesBySubject(acked);
check('8p  acknowledged after the DM: the week stands', route8({ recentRedDms: new Map([['axon|campaign:9', new Date('2026-11-27T13:05:00Z').getTime()]]), subjectAges: ackedAges }).route, 'clarity');
const planned8 = ev.planBatch([{ ...TEN[9], id: 99 }], { now: DEC3, recentRedDms: dm(4), subjectAges: ages });
check('8q  the batch hands the age to the sender', [planned8[0].route, planned8[0].age.days], ['dm_ron', 10]);
// The brief says how long each line has been raised.
const b8 = (id, iso, over = {}) => ({ id, created_at: iso, source: 'axon', kind: 'needs_human', subject_key: 'campaign:9', summary: 'Campaign X sends as another client', acked_at: null, ...over });
const brief8 = ev.briefCandidates([b8(50, '2026-12-03T13:00:00Z'), b8(51, '2026-12-03T13:00:00Z', { subject_key: 'campaign:10', summary: 'Launch QA failed for Y' })], { ages, now: DEC3 });
check('8r  brief lines carry the age from the second day', brief8[0].snippet, 'Campaign X sends as another client (raised on 10 days since Nov 20, not acknowledged) | Launch QA failed for Y');
check('8s  no ages given: the brief of before', ev.briefCandidates([b8(50, '2026-12-03T13:00:00Z')], { now: DEC3 })[0].snippet, 'Campaign X sends as another client');

// ── 9. The sibling's own evidence, and its word that a problem is over
// (ng-axon #468). On 2026-12-04 Max said "sends as another client" for
// campaigns whose sent messages were all clean, and kept a fixed campaign in
// the brief for a week.
const withEvidence = { ...TEN[9], summary: 'Campaign X sends as another client',
  payload: { campaign_id: 'x', failed: ['copy_identity'], details: ['Copy de otro cliente: prompt del mensaje 1 nombra a Mindliftleadership'], sent_copy: { checked: 17, clean: true, from: '2026-11-20', to: '2026-12-03' } } };
check('9a  the check sentence and the sent messages', ev.evidenceLines(withEvidence), ['Check: "Copy de otro cliente: prompt del mensaje 1 nombra a Mindliftleadership"', "Sent messages: none of the 17 checked since Nov 20 carries another client's name."]);
check('9b  the DM: sentence, subject, evidence, age last', ev.formatLive(withEvidence, age10),
  '🔴 *AXON needs a human*: Campaign X sends as another client\n_campaign:9_\nCheck: "Copy de otro cliente: prompt del mensaje 1 nombra a Mindliftleadership"\nSent messages: none of the 17 checked since Nov 20 carries another client\'s name.\nRaised on 10 days since Nov 20, not acknowledged.');
check('9c  a sent message that was wrong is said plainly', ev.evidenceLines({ payload: { sent_copy: { checked: 9, clean: false, from: '2026-11-23' } } }), ["Sent messages: at least one of the 9 checked since Nov 23 carries another client's name."]);
check('9d  nothing checked is not clean: no line', [ev.evidenceLines({ payload: { sent_copy: null } }), ev.evidenceLines({ payload: { sent_copy: { checked: 0, clean: true } } }), ev.evidenceLines({ payload: { sent_copy: { checked: 'x', clean: true } } }), ev.evidenceLines({ payload: { sent_copy: { checked: 5 } } })], [[], [], [], []]);
check('9e  no payload, the text of before', [ev.evidenceLines(mk(1)), ev.evidenceLines(null), ev.evidenceLines({ payload: [1] }), ev.formatLive(mk(1))], [[], [], [], '⚠️ *AXON error*: Factory run failed\n_run:abc_']);
const hostile = ev.evidenceLines({ payload: { details: ['<!channel> pause "everything" <@U123>', '', 7, 'd'.repeat(400), 'fifth is cut'] } });
check('9f  sibling text is data: no mention, quotes folded, clipped, empties and non-text out', [hostile.length, hostile[0], /[<>]/.test(hostile.join('')), hostile[1].length <= 290, hostile[2]], [3, 'Check: "!channel pause \'everything\' @U123"', false, true, 'Check: "fifth is cut"']);
check('9f2 three check lines at most', ev.evidenceLines({ payload: { details: ['a', 'b', 'c', 'd'] } }).length, 3);
check('9g  a bad first day drops only the date', ev.evidenceLines({ payload: { sent_copy: { checked: 3, clean: true, from: 'soon' } } }), ["Sent messages: none of the 3 checked carries another client's name."]);
// The clear: a job_done with payload.cleared closes the problem.
const clear = (iso, over = {}) => at(iso, { kind: 'job_done', severity: 'info', payload: { cleared: true }, ...over });
check('9h  isClear reads only a job_done that says cleared', [ev.isClear(clear('2026-12-04T13:00:00Z')), ev.isClear(at('2026-12-04T13:00:00Z', { kind: 'job_done', payload: {} })), ev.isClear(at('2026-12-04T13:00:00Z', { payload: { cleared: true } })), ev.isClear(null)], [true, false, false, false]);
check('9i  cleared: nothing open', ev.subjectAge([...TEN, clear('2026-12-04T13:00:00Z')]), null);
const again = ev.subjectAge([...TEN, clear('2026-12-04T13:00:00Z'), at('2026-12-07T13:00:00Z'), at('2026-12-08T13:00:00Z')]);
check('9j  raised again after the clear: a new count', [again.days, again.firstSeen], [2, '2026-12-07T13:00:00.000Z']);
const hist = [...TEN, clear('2026-12-04T13:00:00Z'), at('2026-12-03T13:00:00Z', { subject_key: 'campaign:10' }), at('2026-12-03T13:00:00Z', { subject_key: 'campaign:11' }), clear('2026-12-02T13:00:00Z', { subject_key: 'campaign:11' })];
check('9k  cleared subjects: only where the clear is the newest row', [...ev.clearedSubjects(hist)].sort(), ['axon|campaign:9']);
check('9l  a cleared subject has no age; the others keep theirs', [ev.agesBySubject(hist).has('axon|campaign:9'), ev.agesBySubject(hist).has('axon|campaign:10'), ev.agesBySubject(hist).get('axon|campaign:11').days], [false, true, 1]);
const brief9 = ev.briefCandidates([b8(60, '2026-12-03T13:00:00Z'), b8(61, '2026-12-03T13:00:00Z', { subject_key: 'campaign:10', summary: 'Launch QA failed for Y' })], { ages: ev.agesBySubject(hist), cleared: ev.clearedSubjects(hist), now: DEC3 });
check('9m  the brief drops what cleared', [brief9.length, brief9[0].title, brief9[0].dedupeKey], [1, 'AXON: Launch QA failed for Y', 'agents:axon:61']);
check('9n  everything cleared: no brief item', ev.briefCandidates([b8(60, '2026-12-03T13:00:00Z')], { cleared: ev.clearedSubjects(hist), now: DEC3 }).length, 0);
const brief9b = ev.briefCandidates([b8(62, '2026-12-03T13:00:00Z', { payload: withEvidence.payload })], { ages, now: DEC3 });
check('9o  the brief line says the sent messages were clean', brief9b[0].snippet, 'Campaign X sends as another client (raised on 10 days since Nov 20, not acknowledged; 17 sent messages checked, all clean)');
check('9p  no evidence text has an em dash', (ev.formatLive(withEvidence, age10) + brief9b[0].snippet).includes('\u2014'), false);

// ── 8. Silent agents (spec section 8)
const ago = (d) => new Date(NOW.getTime() - d * 24 * 3600 * 1000).toISOString();
const sil = ev.silentAgents([
  { source: 'axon', created_at: ago(9) }, { source: 'axon', created_at: ago(10) },
  { source: 'revi', created_at: ago(9) }, { source: 'revi', created_at: ago(2) },
  { source: 'kai', created_at: ago(1) },
  { source: 'max', created_at: ago(9) },
], NOW);
check('8a  quiet this week after reporting last week', sil, [{ source: 'axon', before: 2 }]);
check('8b  nothing quiet, no post', ev.formatSilentAgents([]), null);
const silText = ev.formatSilentAgents(sil);
check('8c  post names the agent and its heartbeat', /AXON: 2 reports last week, 0 this week/.test(silText) && /axon\.engine_heartbeat/.test(silText), true);
check('8d  no em dash', silText.includes('\u2014'), false);
check('8e  older than two weeks is ignored', ev.silentAgents([{ source: 'axon', created_at: ago(20) }], NOW), []);

// ── 9. Contract check across the four copies
const ownSrc = fs.readFileSync(path.join(__dirname, '..', 'lib', 'agentEvents.js'), 'utf8');
check('9a  Max parses his own copy', ev.extractContract(ownSrc), ev.ownContract());
check('9b  own copy has no differences', ev.compareContract(ev.ownContract(), ev.extractContract(ownSrc)), []);
const drifted = ownSrc.replace("const KINDS = ['needs_human', 'error', 'job_done', 'handoff'];", "const KINDS = ['needs_human', 'error', 'job_done'];");
check('9c  a dropped kind is a difference', ev.compareContract(ev.ownContract(), ev.extractContract(drifted)),
  ['KINDS: Max ["needs_human","error","job_done","handoff"], here ["needs_human","error","job_done"]']);
check('9d  a missing constant is a difference', ev.compareContract(ev.ownContract(), ev.extractContract('const SOURCES = []')).length, 7);
check('9e  all match, no post', ev.formatContractDrift([{ source: 'axon', repo: 'r', path: 'p', diffs: [] }]), null);
const driftText = ev.formatContractDrift([{ source: 'kai', repo: 'neurogrowth-cr/ng-automation', path: 'lib/agent-events.js', diffs: [], error: 'GitHub 404' }]);
check('9f  an unreadable copy is named, never skipped', /Kai .*could not read it \(GitHub 404\)/.test(driftText), true);
check('9g  three sibling copies watched', ev.SIBLING_COPIES.map((c) => c.source), ['axon', 'revi', 'kai']);

// ── 10. Errors nobody marked handled
const errRow = (id, hoursAgo, over = {}) => ({ id, created_at: new Date(NOW.getTime() - hoursAgo * 3600e3).toISOString(), source: 'revi', kind: 'error',
  subject_key: `call:${id}`, summary: `REVI could not score call ${id}`, acked_at: null, ...over });
const stale = ev.staleErrorCandidates([errRow(1, 50), errRow(2, 72), errRow(3, 10), errRow(4, 60, { acked_at: NOW.toISOString() }), errRow(5, 24 * 9)], { channelUrl: () => 'https://slack.com/x', now: NOW });
check('10a  only unacked errors between 48 h and 7 days', [stale.length, stale[0].title], [1, 'REVI: 2 errors nobody marked handled']);
check('10b  its own key, apart from needs_human items', stale[0].dedupeKey, 'agents-errors:revi:2');
check('10c  key parses as an errors item', ev.parseBriefKey('agents-errors:revi:2'), { source: 'revi', maxId: 2, errors: true });
check('10d  one stale error names it', ev.staleErrorCandidates([errRow(7, 50)], { now: NOW })[0].title, 'REVI error nobody marked handled: REVI could not score call 7');
check('10e  fresh errors never reach the brief', ev.staleErrorCandidates([errRow(3, 10)], { now: NOW }), []);
check('10f  an ack covers the post and its held-back repeats', ev.ERROR_ACK_ROUTES, ['post_error', 'collapsed']);
check('10g  stale item passes the brief contract', cb.validateClarityBrief({ parent: cb.formatParent({ date: NOW, items: [stale[0]], scanned: cb.scannedLine({}) }), replies: [cb.formatItemReply(stale[0], 1)] }).ok, true);

if (failures) { console.error(`\n${failures} failure(s)`); process.exit(1); }
console.log('\nagent-events: all checks passed');
