// Rules test for the client attention report and alerts.  Run:  node test/client-attention.test.js
//
// lib/clientAttention.js is pure (no Slack, no network), so it is required
// directly. Two fixtures: the v1 feed is a real snapshot of the dash feed
// taken on 2026-09-24 (21 urgent, 18 watch, 10 in band); the v2 feed is
// hand-written to the v2 contract (owner on every item, counts.adminOnly, one
// fleet item with members), covering the shapes the formatter must handle.
// A third, also hand-written, is a v2 feed that carries `cleared` (the items
// whose problem ended, 2026-12-01), for the "Cleared by itself" marks.
const ca = require('../lib/clientAttention');
const FEED_V1 = require('./fixtures/client-attention-feed.json');
const FEED = require('./fixtures/client-attention-feed-v2.json');
const FEED_CLEARED = require('./fixtures/client-attention-feed-v2-cleared.json');

let failures = 0;
function check(label, actual, expected) {
  const ok = JSON.stringify(actual) === JSON.stringify(expected);
  if (!ok) { failures++; console.error(`FAIL ${label}\n  expected: ${JSON.stringify(expected)}\n  actual:   ${JSON.stringify(actual)}`); }
  else console.log(`ok   ${label}`);
}

const NOW_V1 = new Date('2026-09-24T14:35:00Z');
const NOW = new Date('2026-10-08T14:35:00Z'); // Thu 08:35 CR, 5 minutes after the v2 feed
const clone = (o) => JSON.parse(JSON.stringify(o));
const MENTION = '<!subteam^S0BH988QW1K|@fulfillment>';

// ── 1. Feed checks (fail closed). Both contract versions are accepted during
// the rollout; everything else is refused.
check('1a  v2 feed is usable', ca.checkFeed(FEED, NOW).ok, true);
check('1b  v1 feed is still usable', ca.checkFeed(FEED_V1, NOW_V1).ok, true);
check('1c  stale feed is refused', ca.checkFeed(FEED, new Date('2026-10-08T15:00:00Z')).ok, false);
check('1d  unknown contract version is refused', ca.checkFeed({ ...FEED, contractVersion: 3 }, NOW).ok, false);
const noReason = clone(FEED); noReason.items[3].reason = '';
check('1e  an incomplete item is refused', ca.checkFeed(noReason, NOW).ok, false);
const newline = clone(FEED); newline.items[1].reason = 'two\nlines';
check('1f  a line break in an item is refused', ca.checkFeed(newline, NOW).ok, false);
const noOwner = clone(FEED); delete noOwner.items[1].owner;
check('1g  v2 item without an owner is refused', ca.checkFeed(noOwner, NOW).ok, false);
const badOwner = clone(FEED); badOwner.items[1].owner = 'them';
check('1h  v2 item with an unknown owner is refused', ca.checkFeed(badOwner, NOW).ok, false);
const noAdminOnly = clone(FEED); delete noAdminOnly.counts.adminOnly;
check('1i  v2 feed without counts.adminOnly is refused', ca.checkFeed(noAdminOnly, NOW).ok, false);
const noMembers = clone(FEED); noMembers.items[0].members = [];
check('1j  fleet item without members is refused', ca.checkFeed(noMembers, NOW).ok, false);
const fleetV1 = clone(FEED_V1); fleetV1.items[0].clientId = 'fleet'; fleetV1.items[0].members = [{ clientId: 'x', fingerprint: 'y' }];
check('1k  fleet item in a v1 feed is refused', ca.checkFeed(fleetV1, NOW_V1).ok, false);

// ── 2. The v2 report: fleet first, one card per client, owner tags, drift line.
const report = ca.formatReport(FEED, NOW, { mention: MENTION });
const lines = report.split('\n');
console.log('\n----- v2 report preview -----\n' + report + '\n-----------------------------\n');
check('2a  report passes its own criteria', ca.validateReport(report, FEED, { mention: MENTION }), { ok: true, problems: [] });
check('2b  header names the CR date and mentions @fulfillment once', lines[0], `*Client attention · Thu, Oct 8* ${MENTION}`);
check('2c  mention appears exactly once', report.split(MENTION).length - 1, 1);
check('2d  fleet section comes before the clients', lines.indexOf('*Fleet*') < lines.indexOf('*Clients*'), true);
check('2e  fleet line names the count and the owner', lines[lines.indexOf('*Fleet*') + 1].startsWith('🔴 [ours] Fleet (4 clients): 4 clients stopped sending on 2026-10-06'), true);
const cards = lines.filter((l) => /^(🔴|🟠) \*.+\*$/.test(l));
check('2f  one card per client (4 clients, 5 client items)', cards.length, 4);
check('2g  urgent cards before watch cards, feed order kept', cards, ['🔴 *US Legal - Guido Soto*', '🔴 *Palantier AI - Carlos Jimenez*', '🔴 *Strategia - Andrés Morera*', '🟠 *Flor Lizano Bolaños*']);
const usLegal = lines.indexOf('🔴 *US Legal - Guido Soto*');
check('2h  both US Legal items sit under its card, each with its owner', [lines[usLegal + 1].startsWith('• [client] Prosp says'), lines[usLegal + 2].startsWith('• [ours] No LinkedIn account linked')], [true, true]);
check('2i  every item line carries an owner tag', lines.filter((l) => l.startsWith('• ')).every((l) => /^• \[(ours|client)\] /.test(l)), true);
check('2j  drift line equals counts.adminOnly', lines.includes('🟡 12 clients off benchmark, review on the admin page.'), true);
check('2k  in-band line equals the feed', lines.includes('✅ 10 clients in band.'), true);
check('2l  no "more clients" line when every client fits', lines.some((l) => l.startsWith('…and')), false);
check('2m  no mention when none is configured', ca.formatReport(FEED, NOW).includes('subteam'), false);
check('2n  report without a mention passes when none is configured', ca.validateReport(ca.formatReport(FEED, NOW), FEED).ok, true);

// ── 3. The v1 feed still renders and validates (no owner tags, no drift line).
const reportV1 = ca.formatReport(FEED_V1, NOW_V1);
check('3a  v1 report passes its own criteria', ca.validateReport(reportV1, FEED_V1), { ok: true, problems: [] });
check('3b  v1 item lines have no owner tag', reportV1.split('\n').some((l) => /^• \[/.test(l)), false);
check('3c  v1 report has no drift line', reportV1.includes('off benchmark'), false);
check('3d  v1 report caps the cards and counts the rest', /…and \d+ more clients \(\d+ items\) on the admin page\./.test(reportV1), true);

// ── 4. Card cap: 13 clients, 10 cards, the rest counted with their items.
const big = clone(FEED);
big.items = big.items.filter((i) => i.clientId !== 'fleet');
for (let k = 0; k < 10; k++) {
  big.items.push({ ...clone(FEED.items[5]), clientId: `c-extra-${k}`, clientName: `Extra ${k}`, fingerprint: `ff00000000${k}` });
  big.items.push({ ...clone(FEED.items[5]), clientId: `c-extra-${k}`, clientName: `Extra ${k}`, code: 'acceptance_drop', level: 'urgent', fingerprint: `fe00000000${k}` });
}
const bigReport = ca.formatReport(big, NOW);
const bigLines = bigReport.split('\n');
check('4a  at most MAX_CLIENT_CARDS cards', bigLines.filter((l) => /^(🔴|🟠) \*.+\*$/.test(l)).length, ca.MAX_CLIENT_CARDS);
check('4b  the rest are counted as clients and items', bigLines.find((l) => l.startsWith('…and')), '…and 4 more clients (7 items) on the admin page.');
check('4c  capped report still passes its criteria', ca.validateReport(bigReport, big), { ok: true, problems: [] });

// ── 5. The validator catches a broken report (made to fail on purpose).
check('5a  a dropped item line fails', ca.validateReport(report.replace(/\n• \[ours\] No LinkedIn account linked[^\n]*/, ''), FEED, { mention: MENTION }).ok, false);
check('5b  a dropped card fails', ca.validateReport(report.replace('🟠 *Flor Lizano Bolaños*\n', ''), FEED, { mention: MENTION }).ok, false);
check('5c  a wrong drift number fails', ca.validateReport(report.replace('🟡 12 clients', '🟡 11 clients'), FEED, { mention: MENTION }).ok, false);
check('5d  a wrong in-band number fails', ca.validateReport(report.replace('✅ 10 clients', '✅ 9 clients'), FEED, { mention: MENTION }).ok, false);
check('5e  a second mention fails', ca.validateReport(`${report}\n${MENTION}`, FEED, { mention: MENTION }).ok, false);
check('5f  a missing mention fails when one is configured', ca.validateReport(ca.formatReport(FEED, NOW), FEED, { mention: MENTION }).ok, false);
check('5g  an injected undefined fails', ca.validateReport(report.replace('Reconnect', 'undefined'), FEED, { mention: MENTION }).ok, false);
check('5h  a missing admin link fails', ca.validateReport(report.replace(FEED.adminUrl, 'https://example.com'), FEED, { mention: MENTION }).ok, false);
const untagged = report.replace('• [client] Prosp says', '• Prosp says');
check('5i  a v2 item line without an owner tag fails', ca.validateReport(untagged, FEED, { mention: MENTION }).problems, ['1 item line(s) without an owner tag']);

// ── 6. Alerts: owner tag, fleet shape, dedupe keys, metadata, records.
const alert = ca.formatAlert(FEED.items[1], FEED.adminUrl);
check('6a  alert carries the owner and tells the team how to react', alert, `🔴 *LinkedIn disconnected* · [client] US Legal - Guido Soto: ${FEED.items[1].reason} → ${FEED.items[1].firstMove} <${FEED.adminUrl}|Open>\nReact ✅ here when it is handled, 💤 to snooze 3 days, or mark it in Campaign health.`);
check('2o  report ends with the how-to-act line', lines[lines.length - 1], `[ours] = our team fixes it · [client] = ask the client. When an item is handled, react ✅ on its alert (💤 snoozes 3 days), or mark it in <${FEED.adminUrl}|Campaign health>.`);
check('6b  alert passes its criteria', ca.validateAlert(alert), { ok: true, problems: [] });
const fleetAlert = ca.formatAlert(FEED.items[0], FEED.adminUrl);
check('6c  fleet alert names the count', fleetAlert.startsWith('🔴 *Client attention* · [ours] Fleet (4 clients): 4 clients stopped'), true);
check('6d  fleet alert passes its criteria', ca.validateAlert(fleetAlert).ok, true);
check('6e  v1 alert (no owner) still passes', ca.validateAlert(ca.formatAlert(FEED_V1.items[1], FEED_V1.adminUrl)).ok, true);
check('6f  a malformed alert fails', ca.validateAlert('🔴 Client attention: something').ok, false);
check('6g  alert key is client, code, fingerprint', ca.alertKey(FEED.items[1]), 'attention:c-uslegal:linkedin_disconnected:bb0000000001');
check('6h  fleet member keys use the fleet code and each member fingerprint', ca.memberKeys(FEED.items[0]), [
  'attention:c-action:sending_stopped:aa0000000001',
  'attention:c-factory:sending_stopped:aa0000000002',
  'attention:c-licita:sending_stopped:aa0000000003',
  'attention:c-umc:sending_stopped:aa0000000004',
]);
check('6i  a per-client item has no member keys', ca.memberKeys(FEED.items[1]), []);

const urgentKeys = FEED.items.filter((i) => i.level === 'urgent').map(ca.alertKey);
check('6j  nothing alerted yet: every urgent item is fresh', ca.planAlerts(FEED, new Set()).send.map(ca.alertKey), urgentKeys);
check('6k  already alerted items are skipped', ca.planAlerts(FEED, new Set([urgentKeys[1]])).send.map(ca.alertKey), urgentKeys.filter((k) => k !== urgentKeys[1]));
const allMembers = new Set(ca.memberKeys(FEED.items[0]));
check('6l  a fleet whose members all alerted on their own is not new', ca.planAlerts(FEED, allMembers).send.some((i) => i.clientId === 'fleet'), false);
const someMembers = new Set(ca.memberKeys(FEED.items[0]).slice(0, 2));
check('6m  a fleet with one member never alerted is new', ca.planAlerts(FEED, someMembers).send.some((i) => i.clientId === 'fleet'), true);
const many = clone(FEED);
for (let k = 0; k < 6; k++) many.items.push({ ...clone(FEED.items[4]), clientId: `c-m-${k}`, clientName: `M ${k}`, fingerprint: `ab0000000${k}00` });
const plan = ca.planAlerts(many, new Set());
check('6n  alerts per run are capped with an overflow count', [plan.send.length, plan.overflow], [ca.MAX_ALERTS_PER_RUN, many.items.filter((i) => i.level === 'urgent').length - ca.MAX_ALERTS_PER_RUN]);
check('6o  overflow line', ca.formatAlertOverflow(3, FEED.adminUrl), `🔴 *Client attention* · 3 more urgent items this run: <${FEED.adminUrl}|see the admin page>`);
const typed = (code) => ca.formatAlert({ ...clone(FEED.items[1]), code }, FEED.adminUrl, { mention: MENTION });
check('6o7 each uptime alert opens with its type in bold', ['linkedin_disconnected', 'campaign_stalled', 'leads_running_out'].map((c) => typed(c).split(' · ')[0]), ['🔴 *LinkedIn disconnected*', '🔴 *Campaign stalled*', '🔴 *Leads running out*']);
check('6o8 typed alerts pass their criteria', ['linkedin_disconnected', 'campaign_stalled', 'leads_running_out', 'sending_stopped'].every((c) => ca.validateAlert(typed(c)).ok), true);
check('6o9 any other code keeps the generic title', typed('sending_stopped').startsWith('🔴 *Client attention* · '), true);
check('6o2 an alert can close with the @fulfillment mention and still passes', ca.validateAlert(ca.formatAlert(FEED.items[1], FEED.adminUrl, { mention: MENTION })).ok, true);
check('6o3 the mention ends the alert', ca.formatAlert(FEED.items[1], FEED.adminUrl, { mention: MENTION }).endsWith(`Campaign health. ${MENTION}`), true);
check('6o4 dry-run keys live apart from live keys', [ca.alertKey(FEED.items[1], { dry: true }), ca.memberKeys(FEED.items[0], { dry: true })[0]], ['attention-dry:c-uslegal:linkedin_disconnected:bb0000000001', 'attention-dry:c-action:sending_stopped:aa0000000001']);
check('6o5 items seen only in the dry run are still fresh when alerts go live', ca.planAlerts(FEED, new Set(FEED.items.map((i) => ca.alertKey(i, { dry: true })))).send.map(ca.alertKey), urgentKeys);
check('6o6 a dry run skips what it already sent', ca.planAlerts(FEED, new Set(FEED.items.map((i) => ca.alertKey(i, { dry: true }))), { dry: true }).send.length, 0);

const meta = ca.alertMetadata(FEED.items[0]);
check('6p  metadata carries the item and, for a fleet, its members as strings', [meta.event_type, meta.event_payload.client_id, meta.event_payload.code, typeof meta.event_payload.members, JSON.parse(meta.event_payload.members).length], ['client_attention_alert', 'fleet', 'sending_stopped', 'string', 4]);
check('6q  metadata values are all strings', Object.values(ca.alertMetadata(FEED.items[1]).event_payload).every((v) => typeof v === 'string'), true);
check('6r  per-client metadata has no members key', 'members' in ca.alertMetadata(FEED.items[1]).event_payload, false);
const bigFleet = clone(FEED.items[0]);
bigFleet.members = Array.from({ length: 40 }, (_, k) => ({ clientId: `c${k}`, fingerprint: `f${k}` }));
check('6s  metadata members are capped', JSON.parse(ca.alertMetadata(bigFleet).event_payload.members).length, ca.MAX_METADATA_MEMBERS);

const record = ca.alertRecord(FEED.items[1], { channel: 'C123', ts: '1700000000.000100' }, NOW);
const parsed = ca.parseAlertRecord(record);
check('6t  alert record round-trips with channel, ts and post time', [parsed.clientName, parsed.code, parsed.fingerprint, parsed.channel, parsed.ts, parsed.postedAt], ['US Legal - Guido Soto', 'linkedin_disconnected', 'bb0000000001', 'C123', '1700000000.000100', NOW.toISOString()]);
check('6u  legacy record "name · code" is tolerated', ca.parseAlertRecord('US Legal - Guido Soto · sending_stopped'), { clientName: 'US Legal - Guido Soto', code: 'sending_stopped', fingerprint: null, channel: null, ts: null, postedAt: null });
check('6v  record without a post keeps nulls', JSON.parse(ca.alertRecord(FEED.items[1], null, NOW)).ts, null);
check('6w  no em dashes anywhere in the output', /\u2014/.test(report + reportV1 + alert + fleetAlert), false);

// ── 7. ✅ on an alert: targets from the message metadata, the thread reply,
// and the route's place in index.js (before Route 0, which swallows DM ✅).
const fs = require('fs');
const path = require('path');
const metaItem = ca.alertMetadata(FEED.items[1]).event_payload;
check('7a  per-client target from metadata', ca.handledTargets(metaItem), [{ customerId: 'c-uslegal', signalCode: 'linkedin_disconnected', fingerprint: 'bb0000000001' }]);
const metaFleet = ca.alertMetadata(FEED.items[0]).event_payload;
check('7b  fleet targets are every member with the fleet code', ca.handledTargets(metaFleet).map((t) => `${t.customerId}:${t.signalCode}:${t.fingerprint}`), [
  'c-action:sending_stopped:aa0000000001', 'c-factory:sending_stopped:aa0000000002', 'c-licita:sending_stopped:aa0000000003', 'c-umc:sending_stopped:aa0000000004',
]);
check('7c  broken metadata gives no targets', [ca.handledTargets(null), ca.handledTargets({ code: 'x' }), ca.handledTargets({ client_id: 'fleet', code: 'x', members: 'not json' })], [[], [], []]);
check('7d  thread reply for one client', ca.handledReply('<@U1>', 'handled', 1), 'Marked handled by <@U1>. It comes back if the evidence changes.');
check('7e  thread reply for a fleet', ca.handledReply('<@U1>', 'handled', 4), 'Marked handled by <@U1> for 4 clients. It comes back if the evidence changes.');
check('7f  thread reply for a snooze', ca.handledReply('<@U1>', 'snoozed', 1), 'Snoozed 3 days by <@U1>. It comes back after that.');
const SRC = fs.readFileSync(path.join(__dirname, '..', 'index.js'), 'utf8');
const handler = SRC.slice(SRC.indexOf("slack.event('reaction_added'"));
const caRoute = handler.indexOf("event_type === 'client_attention_alert'");
const route0 = handler.indexOf('Route 0:');
check('7g  the client attention route runs before Route 0 in the reaction handler', caRoute > -1 && route0 > -1 && caRoute < route0, true);
check('7h  the handler never marks anything on its own (only on a human reaction)', /handleClientAttentionReaction\(event, baseEmoji, msg/.test(handler), true);

// ── 8. Friday still-open digest.
const FRI = new Date('2026-10-09T16:00:00Z'); // Fri 10:00 CR
const records = new Map([[ca.alertKey(FEED.items[1]), { postedAt: '2026-10-01T13:00:00Z' }], [ca.alertKey(FEED.items[0]), { postedAt: '2026-10-07T13:00:00Z' }]]);
const digest = ca.formatOpenDigest(FEED, records, FRI, { mention: MENTION });
const digestLines = digest.split('\n');
console.log('\n----- digest preview -----\n' + digest + '\n--------------------------\n');
check('8a  digest passes its criteria', ca.validateOpenDigest(digest, FEED, { mention: MENTION }), { ok: true, problems: [] });
check('8b  header with the mention once', digestLines[0], `*Client attention · still open · Fri, Oct 9* ${MENTION}`);
check('8c  one line per urgent item, with age since the alert', digestLines[1].endsWith('→ open 2 days (alerted Oct 7)') && digestLines[2].endsWith('→ open 8 days (alerted Oct 1)'), true);
check('8d  an item never alerted says so', digestLines.filter((l) => l.endsWith('→ in the report, never alerted')).length, 2);
check('8e  fleet line names the count', digestLines[1].startsWith('🔴 [ours] Fleet (4 clients):'), true);
const quietFeed = { ...clone(FEED), items: FEED.items.filter((i) => i.level !== 'urgent') };
const quietDigest = ca.formatOpenDigest(quietFeed, new Map(), FRI);
check('8f  nothing open reads as a good week', quietDigest.includes('No urgent item is open. Good week.') && ca.validateOpenDigest(quietDigest, quietFeed).ok, true);
check('8h  digest ends with the how-to-act line', digestLines[digestLines.length - 1].startsWith('[ours] = our team fixes it'), true);
check('8g  a dropped digest line fails', ca.validateOpenDigest(digestLines.filter((l) => !l.startsWith('🔴 [ours] Fleet')).join('\n'), FEED, { mention: MENTION }).ok, false);

// ── 9. Monday scorecard.
const sentKeys = [
  { key: 'attention:c-uslegal:linkedin_disconnected:bb0000000001', record: {} },
  { key: 'attention:c-x:sending_stopped:f1', record: {} },
  { key: 'attention:c-y:sending_stopped:f2', record: {} },
  { key: 'attention:c-z:sending_stopped:f3', record: {} },
  { key: 'attention:c-w:acceptance_drop:f4', record: {} },
  { key: 'attention:alerts-armed', record: {} },
];
const actions = [
  { customerId: 'c-x', signalCode: 'sending_stopped', fingerprint: 'f1', action: 'handled', actorUserId: 'slack:U1' },
  { customerId: 'c-x', signalCode: 'sending_stopped', fingerprint: 'f1', action: 'handled', actorUserId: 'user_2' },
  { customerId: 'c-y', signalCode: 'sending_stopped', fingerprint: 'f2', action: 'snoozed', actorUserId: 'user_2' },
  { customerId: 'c-q', signalCode: 'sending_stopped', fingerprint: 'other', action: 'handled', actorUserId: 'user_2' },
];
const rows = ca.buildScorecard({ sent: sentKeys, actions, feed: FEED });
check('9a  rows per code, most sent first, armed key ignored', rows.map((r) => r.code), ['sending_stopped', 'acceptance_drop', 'linkedin_disconnected']);
check('9b  handled counted once per alert, Slack split, snoozed, actions on unsent alerts ignored', rows[0], { code: 'sending_stopped', sent: 3, handled: 1, handledSlack: 1, snoozed: 1, open: 0 });
check('9c  still open comes from the feed', rows.find((r) => r.code === 'linkedin_disconnected').open, 1);
const card = ca.formatScorecard(rows, { days: 28 });
console.log('\n----- scorecard preview -----\n' + card + '\n-----------------------------\n');
check('9d  per-code line', card.split('\n')[1], '• sending_stopped: 3 alerts · 1 handled (1 from Slack) · 1 snoozed · 0 still open');
check('9e  totals line', card.includes('Total: 5 alerts · 1 handled · 1 snoozed · 1 still open'), true);
check('9f  never-acted-on signals named only at 3+ alerts', card.includes('Never acted on') === false, true);
const ignoredRows = ca.buildScorecard({ sent: sentKeys, actions: [], feed: null });
const ignoredCard = ca.formatScorecard(ignoredRows, { feedKnown: false });
check('9g  zero handled across the window is called out', ignoredCard.includes('Nothing was handled or snoozed in this window'), true);
check('9h  unknown feed reads as open unknown', ignoredCard.includes('open unknown'), true);
check('9i  no alerts in the window', ca.formatScorecard([], {}).includes('No alerts were sent in this window.'), true);
check('9j  no em dashes in the digest or scorecard', /\u2014/.test(digest + card + ignoredCard), false);

// ── 10. Monday WBR reminder to Josué (Slack alerts retired 2026-10-14).
const wbr = ca.formatWbrReminder(FEED);
const wbrGroups = ca.groupByClient(FEED.items);
const wbrUrgent = wbrGroups.filter((g) => g.level === 'urgent').length;
check('10a reminder carries the urgent client count', wbr.includes(`🔴 ${wbrUrgent} cliente`), true);
check('10b reminder links Campaign health', wbr.includes(`<${FEED.adminUrl}|Abrir Campaign health>`), true);
const wbrNoFeed = ca.formatWbrReminder(null);
check('10c no feed still sends the link', wbrNoFeed.includes('<https://dash.neurogrowth.io/admin/campaign-health|Abrir Campaign health>'), true);
check('10d no feed sends no counts', /🔴|🟠/.test(wbrNoFeed), false);
check('10e empty feed says nothing is open', ca.formatWbrReminder({ ...FEED, items: [] }).includes('Hoy no hay alertas abiertas.'), true);
check('10f no banned tokens or em dashes', /undefined|null|NaN|\u2014/.test(wbr + wbrNoFeed), false);

// ── 11. Cleared marks: when a problem ends, Max marks his own alert.
const NOW_C = new Date('2026-12-01T16:35:00Z'); // 5 minutes after the cleared feed
const CH = 'C0MARKTECH';
const rec = (key, postedAt, extra = {}) => ({ key, record: ca.parseAlertRecord(JSON.stringify({ clientName: 'x', code: key.split(':')[2], fingerprint: key.split(':')[3], channel: CH, ts: `${Math.floor(Date.parse(postedAt) / 1000)}.000100`, postedAt, ...extra })) });
const K_US_1 = 'attention:c-uslegal:linkedin_disconnected:bb00000000w1';
const K_US_2 = 'attention:c-uslegal:linkedin_disconnected:bb00000000w2';
const K_PAL = 'attention:c-palantier:campaign_stalled:cc00000000w1';
const K_STR = 'attention:c-strategia:leads_running_out:dd00000000w1';
const FLEET_MEMBERS = [['c-action', 'aa0000000001'], ['c-factory', 'aa0000000002'], ['c-licita', 'aa0000000003'], ['c-umc', 'aa0000000004']];
const K_FLEET = 'attention:fleet:campaign_stalled:f1ee7c0ffee1';
const fleetRec = (key) => rec(key, '2026-11-27T16:00:00.000Z', { clientName: 'Fleet', fingerprint: 'f1ee7c0ffee1', ts: '1764259200.000100', members: FLEET_MEMBERS });
const K_REOPEN = 'attention:c-reopen:campaign_stalled:9900000000a1';
const RECORDS = [
  rec(K_US_1, '2026-11-24T15:30:00.000Z'),
  rec(K_US_2, '2026-11-30T13:00:00.000Z'),
  rec(K_PAL, '2026-11-27T15:00:00.000Z'),
  rec(K_STR, '2026-11-06T15:00:00.000Z'),
  fleetRec(K_FLEET),
  ...FLEET_MEMBERS.map(([id, fp]) => fleetRec(`attention:${id}:campaign_stalled:${fp}`)),
  rec(K_REOPEN, '2026-11-25T15:30:00.000Z'),
];
const keysOf = (plan) => plan.send.map((m) => m.key);

check('11a the cleared feed still passes the feed checks (unknown field ignored)', ca.checkFeed(FEED_CLEARED, NOW_C).ok, true);
check('11b a feed without `cleared` has nothing to mark', [ca.clearedEntries(FEED).length, ca.planCleared(FEED, RECORDS, new Set())], [0, { bundles: [], send: [], parents: [], overflow: 0, held: 0, check: [] }]);
const junk = { ...clone(FEED_CLEARED), cleared: [null, 'x', { clientId: 'c1', clientName: 'A', code: 'campaign_stalled', openedAt: 'never', clearedAt: '2026-12-01T10:00:00Z' }, { clientId: 'c1', clientName: 'A', code: 'campaign_stalled', openedAt: '2026-12-01T10:00:00Z' }, { clientId: 'c1', clientName: 'A\nB', code: 'campaign_stalled', openedAt: '2026-11-30T10:00:00Z', clearedAt: '2026-12-01T10:00:00Z' }, { clientId: 'c1', clientName: 'A', code: 'campaign_stalled', openedAt: '2026-12-01T10:00:00Z', clearedAt: '2026-11-30T10:00:00Z' }] };
check('11c incomplete or impossible cleared entries are dropped', ca.clearedEntries(junk).length, 0);
check('11d a `cleared` that is not a list reads as empty', ca.clearedEntries({ ...FEED_CLEARED, cleared: 'yes' }).length, 0);
check('11e cleared key sits apart from the alert key', ca.clearedKey(K_PAL), `attention-cleared:${K_PAL}`);
check('11f dry-run cleared keys differ from live ones', [ca.clearedKey(K_PAL, { dry: true }), ca.clearedKey(K_PAL, { dry: true }) === ca.clearedKey(K_PAL)], [`attention-cleared-dry:${K_PAL}`, false]);

const planC = ca.planCleared(FEED_CLEARED, RECORDS, new Set());
check('11g alerts posted while the problem was open are marked, oldest clear first, every week of a long one', keysOf(planC), ['attention:c-action:campaign_stalled:aa0000000001', K_STR, 'attention:c-factory:campaign_stalled:aa0000000002', K_PAL, K_US_1, K_US_2]);
check('11h each mark carries the entry, where the alert is and its own key', (({ entry, channel, ts, clearedKey, fleet }) => [entry.clientName, channel, ts, clearedKey, fleet])(planC.send.find((m) => m.key === K_PAL)), ['Palantier AI - Carlos Jimenez', CH, `${Date.parse('2026-11-27T15:00:00.000Z') / 1000}.000100`, `attention-cleared:${K_PAL}`, false]);
const outside = [
  rec('attention:c-palantier:campaign_stalled:old', '2026-11-20T15:00:00.000Z'), // an earlier problem
  rec('attention:c-palantier:campaign_stalled:late', '2026-11-30T21:00:00.000Z'), // after it cleared
  rec('attention:c-palantier:leads_running_out:other', '2026-11-28T15:00:00.000Z'), // another signal
  rec('attention:c-palantier-2:campaign_stalled:other', '2026-11-28T15:00:00.000Z'), // another client
];
check('11i an alert outside the time the problem was open is not matched, nor another signal or client', keysOf(ca.planCleared(FEED_CLEARED, outside, new Set())), []);
check('11j an alert posted minutes before the dash recorded the start still matches; hours before does not', keysOf(ca.planCleared(FEED_CLEARED, [rec('attention:c-palantier:campaign_stalled:a', '2026-11-27T14:30:00.000Z'), rec('attention:c-palantier:campaign_stalled:b', '2026-11-27T11:00:00.000Z')], new Set())), ['attention:c-palantier:campaign_stalled:a']);
check('11k a seeded entry accepts alerts up to 30 days before its recorded start', keysOf(ca.planCleared(FEED_CLEARED, [rec('attention:c-strategia:leads_running_out:a', '2026-10-28T15:00:00.000Z'), rec('attention:c-strategia:leads_running_out:b', '2026-10-25T15:00:00.000Z')], new Set())), ['attention:c-strategia:leads_running_out:a']);
check('11l without `seeded` the same 20-day-old alert is not matched', keysOf(ca.planCleared(FEED_CLEARED, [rec('attention:c-palantier:campaign_stalled:a', '2026-11-07T15:00:00.000Z')], new Set())), []);
const noMessage = [
  { key: 'attention:c-palantier:campaign_stalled:legacy', record: ca.parseAlertRecord('Palantier AI - Carlos Jimenez · campaign_stalled') },
  { key: 'attention:c-palantier:campaign_stalled:seed', record: ca.parseAlertRecord(ca.alertRecord({ clientName: 'Palantier', code: 'campaign_stalled', fingerprint: 'seed' }, null, new Date('2026-11-28T15:00:00Z'))) },
];
check('11m legacy records (no post time) and records with no message are skipped', keysOf(ca.planCleared(FEED_CLEARED, noMessage, new Set())), []);
check('11n an alert already marked is skipped', keysOf(ca.planCleared(FEED_CLEARED, RECORDS, new Set([ca.clearedKey(K_PAL), ca.clearedKey(K_US_1)]))).filter((k) => k === K_PAL || k === K_US_1 || k === K_US_2), [K_US_2]);
check('11o marks seen only in the dry run are still open when the mode goes live', keysOf(ca.planCleared(FEED_CLEARED, RECORDS, new Set(planC.send.map((m) => ca.clearedKey(m.key, { dry: true }))))).length, planC.send.length);
check('11p a dry run skips what it already listed', ca.planCleared(FEED_CLEARED, RECORDS, new Set(planC.send.map((m) => ca.clearedKey(m.key, { dry: true }))), { dry: true }).send.length, 0);
check('11q an alert is held while the same client and signal is open again', [planC.held, keysOf(planC).includes(K_REOPEN)], [1, false]);
const closed = { ...clone(FEED_CLEARED), items: [] };
check('11r and marked once it is no longer open', keysOf(ca.planCleared(closed, RECORDS, new Set())).includes(K_REOPEN), true);

// Fleet alerts: one message for several clients. Each cleared client gets a
// thread reply; the alert itself is edited only when all of them have cleared.
const fleetMarks = planC.send.filter((m) => m.fleet);
check('11s partial fleet: a reply per cleared member, the fleet alert is not edited', [fleetMarks.map((m) => m.entry.clientName), fleetMarks.every((m) => m.ts === '1764259200.000100'), planC.parents], [['Action Coach - Jacobo Lau', 'Factory - William Umaña'], true, []]);
const fullFleet = clone(FEED_CLEARED);
fullFleet.cleared.push({ clientId: 'c-licita', clientName: 'Licita CR - Kenneth Ramirez', code: 'campaign_stalled', openedAt: '2026-11-27T15:12:00.000Z', clearedAt: '2026-12-01T15:12:00.000Z', seeded: false });
fullFleet.cleared.push({ clientId: 'c-umc', clientName: 'UMC de Costa Rica - Carmen Mora', code: 'campaign_stalled', openedAt: '2026-11-27T15:12:00.000Z', clearedAt: '2026-11-29T15:12:00.000Z', seeded: false });
const planFull = ca.planCleared(fullFleet, RECORDS, new Set());
const memberCleared = FLEET_MEMBERS.map(([id, fp]) => ca.clearedKey(`attention:${id}:campaign_stalled:${fp}`));
check('11t full fleet: four replies and the fleet alert is edited, dated by the last member to clear', [planFull.send.filter((m) => m.fleet).length, planFull.parents], [4, [{ key: K_FLEET, clearedKey: ca.clearedKey(K_FLEET), channel: CH, ts: '1764259200.000100', memberClearedKeys: memberCleared, clearedAt: '2026-12-01T15:12:00.000Z' }]]);
check('11u members marked on earlier runs count toward a full fleet', ca.planCleared(fullFleet, RECORDS, new Set(memberCleared.slice(0, 3))).parents.length, 1);
const allMembersMarked = ca.planCleared(fullFleet, RECORDS, new Set(memberCleared));
check('11v every member marked but the fleet alert not yet: only the edit is left', [allMembersMarked.send.filter((m) => m.fleet).length, allMembersMarked.parents.length], [0, 1]);
check('11w a fleet alert already edited is left alone', ca.planCleared(fullFleet, RECORDS, new Set([...memberCleared, ca.clearedKey(K_FLEET)])).parents, []);
check('11x the plan names every key it needs read first', [K_PAL, K_FLEET, 'attention:c-licita:campaign_stalled:aa0000000003'].every((k) => planC.check.includes(ca.clearedKey(k))), true);

const manyCleared = { ...clone(FEED_CLEARED), items: [], cleared: [] };
const manyRecords = [];
for (let k = 0; k < 14; k++) {
  manyCleared.cleared.push({ clientId: `c-n-${k}`, clientName: `N ${k}`, code: 'campaign_stalled', openedAt: '2026-11-27T15:00:00.000Z', clearedAt: `2026-11-30T${String(k).padStart(2, '0')}:00:00.000Z`, seeded: false });
  manyRecords.push(rec(`attention:c-n-${k}:campaign_stalled:fp${k}`, '2026-11-27T16:00:00.000Z'));
}
const planMany = ca.planCleared(manyCleared, manyRecords, new Set());
check('11y at most 10 marks per run, the rest wait', [ca.MAX_CLEARED_PER_RUN, planMany.send.length, planMany.overflow, planMany.send[0].entry.clientName], [10, 10, 4, 'N 0']);
check('11z a fleet alert waits while one of its members is past the cap', ca.planCleared(fullFleet, RECORDS, new Set(), { max: 3 }).parents, []);

// Texts.
const usEntry = FEED_CLEARED.cleared[0];
const MENTION_LINE = `React ✅ here when it is handled, 💤 to snooze 3 days, or mark it in Campaign health. ${MENTION}`;
const original = ca.formatAlert(FEED.items[1], FEED.adminUrl, { mention: MENTION });
const edited = ca.formatClearedEdit(original, usEntry);
const replyC = ca.formatClearedReply(usEntry);
const seededReply = ca.formatClearedReply(FEED_CLEARED.cleared[2]);
console.log('\n----- cleared preview -----\n' + edited + '\n' + replyC + '\n' + seededReply + '\n---------------------------\n');
check('12a the edit opens with the clear time in Costa Rica and strikes the original line, link kept', edited, `✅ Cleared by itself (Dec 1, 10:12 AM) · ~🔴 *LinkedIn disconnected* · [client] US Legal - Guido Soto: ${FEED.items[1].reason} → ${FEED.items[1].firstMove}~ <${FEED.adminUrl}|Open>`);
check('12b the "React" line and the @fulfillment mention are gone', [original.includes(MENTION_LINE), edited.includes('React'), edited.includes('subteam'), edited.includes('\n')], [true, false, false, false]);
check('12c the edit passes its criteria', ca.validateCleared(edited, { kind: 'edit' }), { ok: true, problems: [] });
check('12d editing twice changes nothing', ca.formatClearedEdit(edited, usEntry), edited);
check('12e the thread reply', replyC, '✅ Cleared by itself: US Legal - Guido Soto · LinkedIn disconnected. Open since Nov 24, cleared Dec 1. Nothing to do.');
check('12f a seeded entry says "before"', seededReply, '✅ Cleared by itself: Strategia - Andrés Morera · Leads running out. Open since before Nov 26, cleared Nov 29. Nothing to do.');
check('12g replies pass their criteria', FEED_CLEARED.cleared.map((e) => ca.validateCleared(ca.formatClearedReply(e)).ok), FEED_CLEARED.cleared.map(() => true));
check('12h a fleet alert and a v1 alert edit cleanly too', [ca.formatAlert(FEED.items[0], FEED.adminUrl, { mention: MENTION }), ca.formatAlert(FEED_V1.items[1], FEED_V1.adminUrl)].map((t) => ca.validateCleared(ca.formatClearedEdit(t, usEntry), { kind: 'edit' }).ok), [true, true]);
check('12i a tilde in the alert cannot break the strike', ca.validateCleared(ca.formatClearedEdit(original.replace('not connected', 'not ~connected~'), usEntry), { kind: 'edit' }).ok, true);
check('12j an unknown signal keeps the generic name', ca.formatClearedReply({ ...usEntry, code: 'sending_stopped' }).includes(' · Client attention. Open since'), true);
check('12k broken texts fail', [
  ca.validateCleared(replyC.replace('Nov 24', 'undefined')).ok,
  ca.validateCleared(`${replyC} ${MENTION}`).ok,
  ca.validateCleared('✅ Cleared: something').ok,
  ca.validateCleared(replyC, { kind: 'edit' }).ok,
  ca.validateCleared(ca.formatClearedEdit('', usEntry), { kind: 'edit' }).ok,
  ca.validateCleared(`${edited}\n${MENTION_LINE}`, { kind: 'edit' }).ok,
], [false, false, false, false, false, false]);
const clearedRow = JSON.parse(ca.clearedRecord(planC.send.find((m) => m.key === K_PAL), { edited: true }, NOW_C));
check('12l the saved mark keeps where and when, never a "handled"', [clearedRow.code, clearedRow.channel, clearedRow.clearedAt, clearedRow.edited, clearedRow.markedAt, 'handled' in clearedRow, 'action' in clearedRow], ['campaign_stalled', CH, '2026-11-30T20:42:00.000Z', true, NOW_C.toISOString(), false, false]);
const dryDm = ca.formatClearedDryRun([{ reply: replyC, edit: edited, link: 'https://example.slack.com/archives/C1/p1' }, { reply: seededReply, note: 'the alert message no longer exists' }], { channel: '#ng-marktech-internal', fleetAlerts: 1, overflow: 2 });
console.log('\n----- cleared dry run preview -----\n' + dryDm + '\n-----------------------------------\n');
check('12m the dry-run DM says nothing was edited and lists each alert', [dryDm.split('\n')[0], dryDm.split('\n').filter((l) => l.startsWith('• ')).length], ['[DRY RUN] Client attention: 2 alerts in #ng-marktech-internal would be marked as cleared. Nothing was edited or posted there.', 2]);
check('12n no banned tokens, mentions or dashes in any cleared text', /undefined|null|NaN|\[object Object\]|<!subteam|\u2014|\u2013| - Cleared/.test(edited + replyC + seededReply + dryDm), false);

// The I/O block in index.js: what it must and must not do.
const clearedSrc = SRC.slice(SRC.indexOf('// ── Cleared marks'), SRC.indexOf("cron.schedule('*/30 7-19 * * 1-5', wrapCronJob('runClientAttentionAlerts'"));
const alertsSrc = SRC.slice(SRC.indexOf('async function runClientAttentionAlerts()'), SRC.indexOf('// ── Cleared marks'));
check('13a the alerts run ends by marking cleared alerts with the feed it already loaded', /await runClientAttentionCleared\(feed\)/.test(alertsSrc), true);
check('13b the kill switch stops it', /async function runClientAttentionCleared\(feed\) \{\n  if \(clientAttentionDisabled\(\)\) return;/.test(clearedSrc), true);
check('13c no bot reaction (a bot ✅ would read as handled)', /reactions\.(add|remove)/.test(clearedSrc), false);
check('13d nothing is written to the dash and nobody is mentioned', [/client-attention\/actions/.test(clearedSrc), /fetch\(/.test(clearedSrc), /fulfillmentMention|subteam/.test(clearedSrc), /reply_broadcast/.test(clearedSrc)], [false, false, false, false]);
check('13e the only posts are thread replies and the dry-run DM to Ron', (clearedSrc.match(/chat\.postMessage\(\{[^}]*/g) || []).map((c) => (/thread_ts/.test(c) ? 'thread' : /channel: RON_SLACK_ID/.test(c) ? 'ron' : 'other')).sort(), ['ron', 'thread']);
check('13f live only when CLIENT_ATTENTION_CLEARED_MODE=live, and the Clarity brief tracks the flag', [/process\.env\.CLIENT_ATTENTION_CLEARED_MODE \|\| ''\) === 'live'/.test(SRC), /\{ env: 'CLIENT_ATTENTION_CLEARED_MODE', liveWhen: \(v\) => v === 'live' \}/.test(SRC)], [true, true]);
check('13g a mark is saved only after Slack took the reply', clearedSrc.indexOf('thread_ts: mark.ts') < clearedSrc.lastIndexOf('saveClientAttentionCleared(mark.clearedKey') && clearedSrc.indexOf('thread_ts: mark.ts') > -1, true);

// ── 15. Bundles (Ron, 2026-12-03): one cleared client and signal with
// several alerts. Every alert is edited; only the newest gets the reply.
const UBU = { clientId: 'c-ubuntu', clientName: 'Ubuntu Tech', code: 'campaign_stalled', openedAt: '2026-11-18T15:12:00.000Z', clearedAt: '2026-12-04T15:12:00.000Z', seeded: false };
const UBU_POSTS = ['2026-11-18T16:00:00.000Z', '2026-11-23T16:00:00.000Z', '2026-11-26T16:00:00.000Z', '2026-11-30T16:00:00.000Z', '2026-12-03T16:00:00.000Z'];
const UBU_RECORDS = UBU_POSTS.map((at, k) => rec(`attention:c-ubuntu:campaign_stalled:w${k + 1}`, at));
const UBU_KEYS = UBU_RECORDS.map((r) => r.key);
const UBU_NEWEST = UBU_RECORDS[4];
const UBU_FEED = { ...clone(FEED_CLEARED), items: [], cleared: [UBU] };
const shuffled = [UBU_RECORDS[3], UBU_RECORDS[0], UBU_RECORDS[4], UBU_RECORDS[2], UBU_RECORDS[1]];
const planU = ca.planCleared(UBU_FEED, shuffled, new Set());
check('15a five alerts for one client and signal are one bundle, oldest first, newest last', [planU.bundles.length, planU.bundles[0].marks.map((m) => m.key)], [1, UBU_KEYS]);
check('15b every alert is edited and only the newest gets the reply', [planU.send.map((m) => m.edit), planU.send.map((m) => m.reply)], [[true, true, true, true, true], [false, false, false, false, true]]);
check('15c the bundle knows how many earlier alerts go with the reply', [planU.bundles[0].earlierPlanned, planU.bundles[0].earlierDone, planU.bundles[0].replyDone], [4, 0, false]);
const REPLY_5 = '✅ Cleared by itself: Ubuntu Tech · Campaign stalled. Open since Nov 18, cleared Dec 4. 4 earlier alerts for this were also marked. Nothing to do.';
check('15d the reply names the earlier alerts', ca.formatClearedReply(UBU, { earlier: 4 }), REPLY_5);
check('15e one earlier alert reads in the singular', ca.formatClearedReply(UBU, { earlier: 1 }), '✅ Cleared by itself: Ubuntu Tech · Campaign stalled. Open since Nov 18, cleared Dec 4. 1 earlier alert for this was also marked. Nothing to do.');
check('15f a single alert keeps the old wording exactly', [ca.formatClearedReply(UBU), ca.formatClearedReply(UBU, { earlier: 0 }), ca.formatClearedReply(usEntry, { earlier: 0 }) === replyC], ['✅ Cleared by itself: Ubuntu Tech · Campaign stalled. Open since Nov 18, cleared Dec 4. Nothing to do.', '✅ Cleared by itself: Ubuntu Tech · Campaign stalled. Open since Nov 18, cleared Dec 4. Nothing to do.', true]);
check('15g bundle replies pass their criteria', [0, 1, 2, 4, 12].map((n) => ca.validateCleared(ca.formatClearedReply(UBU, { earlier: n })).ok), [true, true, true, true, true]);
check('15h broken bundle wording fails', [
  REPLY_5.replace('4 earlier alerts', '0 earlier alerts'),
  REPLY_5.replace('4 earlier alerts for this were', '1 earlier alerts for this were'),
  REPLY_5.replace('4 earlier alerts', 'NaN earlier alerts'),
  REPLY_5.replace(' Nothing to do.', ''),
  `${REPLY_5} ${MENTION}`,
].map((t) => ca.validateCleared(t).ok), [false, false, false, false, false]);
check('15i no em dash, en dash or spaced hyphen in the bundle reply', /\u2014|\u2013| - /.test(REPLY_5 + ca.formatClearedReply(UBU, { earlier: 1 })), false);
const olderMarked = new Set(UBU_KEYS.slice(0, 4).map((k) => ca.clearedKey(k)));
const planRetry = ca.planCleared(UBU_FEED, UBU_RECORDS, olderMarked);
check('15j older alerts marked, newest not (its reply failed): only the newest is left, and it still counts the four', [planRetry.send.map((m) => [m.key, m.edit, m.reply]), planRetry.bundles[0].earlierDone], [[[UBU_NEWEST.key, true, true]], 4]);
const planLate = ca.planCleared(UBU_FEED, UBU_RECORDS, new Set([ca.clearedKey(UBU_NEWEST.key), ca.clearedKey(UBU_KEYS[0])]));
check('15k newest already marked: the older ones are edited and nobody gets a second reply', [planLate.send.map((m) => m.key), planLate.send.some((m) => m.reply), planLate.bundles[0].replyDone], [UBU_KEYS.slice(1, 4), false, true]);

// The cap counts bundles and never splits one.
const capFeed = { ...clone(FEED_CLEARED), items: [], cleared: [] };
const capRecords = [];
for (let k = 0; k < 12; k++) {
  capFeed.cleared.push({ clientId: `c-b-${k}`, clientName: `B ${k}`, code: 'campaign_stalled', openedAt: '2026-11-10T15:00:00.000Z', clearedAt: `2026-11-30T${String(k).padStart(2, '0')}:00:00.000Z`, seeded: false });
  for (let w = 0; w < 3; w++) capRecords.push(rec(`attention:c-b-${k}:campaign_stalled:w${w}`, `2026-11-${11 + w * 7}T16:${String(k).padStart(2, '0')}:00.000Z`));
}
const planCap = ca.planCleared(capFeed, capRecords, new Set());
const repliesPerBundle = planCap.bundles.map((b) => b.marks.filter((m) => m.reply).length);
check('15l the cap is 10 bundles, each whole: 30 alerts go, 6 wait', [planCap.bundles.length, planCap.send.length, planCap.overflow, planCap.bundles.every((b) => b.marks.length === 3)], [10, 30, 6, true]);
check('15m one reply per client and signal under the cap, never two', [repliesPerBundle.every((n) => n === 1), new Set(planCap.send.filter((m) => m.reply).map((m) => `${m.entry.clientId}:${m.entry.code}`)).size], [true, 10]);
check('15n a bundle bigger than the cap still goes whole', ca.planCleared(UBU_FEED, UBU_RECORDS, new Set(), { max: 1 }).send.length, 5);
const afterCap = ca.planCleared(capFeed, capRecords, new Set(planCap.send.map((m) => m.clearedKey)));
check('15o the next run takes the bundles that waited, with their own single reply', [afterCap.bundles.map((b) => b.entry.clientId), afterCap.send.filter((m) => m.reply).length], [['c-b-10', 'c-b-11'], 2]);

// A fleet message and plain alerts on the same entry: the one reply goes on
// the newest plain alert; the fleet message only gets its mark saved.
const ACTION_FLEET = 'attention:c-action:campaign_stalled:aa0000000001';
const mixedLate = [...RECORDS, rec('attention:c-action:campaign_stalled:p1', '2026-11-28T10:00:00.000Z')];
const mixedEarly = [...RECORDS, rec('attention:c-action:campaign_stalled:p0', '2026-11-27T15:30:00.000Z')];
const actionMarks = (rows) => ca.planCleared({ ...clone(FEED_CLEARED), items: [] }, rows, new Set()).bundles.find((b) => b.entry.clientId === 'c-action').marks.map((m) => [m.key, m.fleet, m.edit, m.reply]);
check('15p fleet message plus a newer plain alert: the reply is on the plain alert', actionMarks(mixedLate), [['attention:c-action:campaign_stalled:p1', false, true, true], [ACTION_FLEET, true, false, false]]);
check('15q fleet message plus an older plain alert: the reply is still on the plain alert', actionMarks(mixedEarly), [['attention:c-action:campaign_stalled:p0', false, true, true], [ACTION_FLEET, true, false, false]]);
check('15r only a fleet message: the reply stays on it, with no edit', actionMarks(RECORDS), [[ACTION_FLEET, true, false, true]]);
const dryBundle = ca.formatClearedDryRun([{ reply: REPLY_5, alerts: 5, edit: edited, link: 'https://example.slack.com/archives/C1/p5' }, { reply: replyC, alerts: 1, link: 'https://example.slack.com/archives/C1/p1' }], { channel: '#ng-marktech-internal', overflow: 3 });
console.log('\n----- bundle dry run preview -----\n' + dryBundle + '\n----------------------------------\n');
check('15s dry-run DM: one line per bundle, the alert count and the link to the newest', [dryBundle.split('\n')[0], dryBundle.split('\n').filter((l) => l.startsWith('• ')), dryBundle.split('\n').pop()], [
  '[DRY RUN] Client attention: 6 alerts in #ng-marktech-internal would be marked as cleared. Nothing was edited or posted there.',
  [`• ${REPLY_5} Edits 5 alerts. <https://example.slack.com/archives/C1/p5|See the newest alert>`, `• ${replyC} <https://example.slack.com/archives/C1/p1|See the newest alert>`],
  '3 more alerts wait for the next run (at most 10 clients per run).',
]);
check('15t no banned tokens or dashes in the bundle dry run', [/undefined|null|NaN|\[object Object\]|<!subteam|\u2014|\u2013/.test(dryBundle), / - /.test(ca.formatClearedDryRun([{ reply: REPLY_5, alerts: 5, link: 'https://example.slack.com/p5' }], { channel: '#c', fleetAlerts: 1, overflow: 3 }))], [false, false]);

// ── 14. The marking code itself, run against stubs (no Slack, no database).
// The block is cut out of index.js and given fake Slack and agent_knowledge.
function harness({ live = true, disabled = false, rows = RECORDS, updateError = null } = {}) {
  const store = new Map(rows.map((r) => [r.key, JSON.stringify(r.record)]));
  const calls = { update: [], post: [], history: 0, reads: 0, log: [] };
  const messages = new Map();
  for (const r of rows) {
    if (!r.record.ts || messages.has(r.record.ts)) continue;
    messages.set(r.record.ts, { ts: r.record.ts, text: ca.formatAlert(FEED.items[1], FEED.adminUrl, { mention: MENTION }), metadata: { event_type: 'client_attention_alert', event_payload: {} } });
  }
  const state = { updateError };
  const slack = { client: {
    conversations: { history: async ({ latest }) => { calls.history += 1; return { messages: messages.has(latest) ? [messages.get(latest)] : [] }; } },
    chat: {
      update: async (args) => { if (state.updateError) throw state.updateError; if (state.failUpdateTs === args.ts) throw new Error('edit failed'); calls.update.push(args); messages.get(args.ts).text = args.text; return { ok: true }; },
      postMessage: async (args) => { if (state.failPost && state.failPost.test(args.text)) throw new Error('reply failed'); calls.post.push(args); return { ok: true, channel: args.channel, ts: '1.1' }; },
      getPermalink: async ({ message_ts }) => ({ permalink: `https://example.slack.com/p${message_ts}` }),
    },
  } };
  const query = () => {
    const f = {};
    const q = {
      select: () => q, eq: () => q, gte: () => q, order: () => q,
      like: (_c, pattern) => { f.prefix = pattern.replace('%', ''); return q; },
      in: (_c, keys) => { f.keys = keys; return q; },
      range: (from, to) => { f.range = [from, to]; return q; },
      then: (resolve) => {
        calls.reads += 1;
        let keys = [...store.keys()].filter((k) => (f.keys ? f.keys.includes(k) : k.startsWith(f.prefix))).sort();
        if (f.range) keys = keys.slice(f.range[0], f.range[1] + 1);
        resolve({ data: keys.map((k) => ({ key: k, value: store.get(k) })), error: null });
      },
    };
    return q;
  };
  const run = new Function('slack', 'supabase', 'clientAttention', 'upsertKnowledge', 'logActivity', 'RON_SLACK_ID', 'CLIENT_ATTENTION_CHANNEL', 'clientAttentionDisabled', 'clientAttentionClearedLive',
    `${clearedSrc}\nreturn runClientAttentionCleared;`)(
    slack, { from: query }, ca,
    async (_category, key, value) => { store.set(key, value); return 'Knowledge saved'; },
    (entry) => calls.log.push(entry), 'URON', '#ng-marktech-internal', () => disabled, () => live);
  return { run, calls, store, state, messages };
}
const clearedKeysIn = (store, prefix = 'attention-cleared:') => [...store.keys()].filter((k) => k.startsWith(prefix)).sort();
const quiet = (fn) => async (...args) => { const e = console.error; console.error = () => {}; try { return await fn(...args); } finally { console.error = e; } };

(async () => {
  const one = { ...clone(FEED_CLEARED), items: [], cleared: [FEED_CLEARED.cleared[1]] }; // Palantier only
  const palTs = RECORDS.find((r) => r.key === K_PAL).record.ts;

  const a = harness();
  await a.run(one);
  check('14a live: the alert is edited once, in place, text only (Slack keeps the metadata)', [a.calls.update.length, Object.keys(a.calls.update[0]).sort(), a.calls.update[0].ts, ca.validateCleared(a.calls.update[0].text, { kind: 'edit' }).ok], [1, ['channel', 'text', 'ts'], palTs, true]);
  check('14b live: one reply, in the thread of the alert, no mention', a.calls.post.map((c) => [c.channel, c.thread_ts, c.text]), [[CH, palTs, '✅ Cleared by itself: Palantier AI - Carlos Jimenez · Campaign stalled. Open since Nov 27, cleared Nov 30. Nothing to do.']]);
  check('14c live: the mark is saved under its own key and the alert row is untouched', [clearedKeysIn(a.store), a.store.get(K_PAL) === JSON.stringify(RECORDS.find((r) => r.key === K_PAL).record)], [[ca.clearedKey(K_PAL)], true]);
  await a.run(one);
  check('14d a second run does nothing more', [a.calls.update.length, a.calls.post.length], [1, 1]);

  const b = harness({ updateError: new Error('ratelimited') });
  await quiet(b.run)(one);
  check('14e a failed edit: no reply, no mark saved, the failure is logged', [b.calls.post.length, clearedKeysIn(b.store), b.calls.log.some((l) => l.status === 'error' && /ratelimited/.test(l.error_message))], [0, [], true]);
  b.state.updateError = null;
  await b.run(one);
  check('14f and it is tried again on the next run', [b.calls.update.length, b.calls.post.length, clearedKeysIn(b.store)], [1, 1, [ca.clearedKey(K_PAL)]]);

  const refused = Object.assign(new Error('An API error occurred: edit_window_closed'), { data: { error: 'edit_window_closed' } });
  const c = harness({ updateError: refused });
  await c.run(one);
  check('14g an edit Slack refuses for good still gets the reply, and the mark says it was not edited', [c.calls.post.length, JSON.parse(c.store.get(ca.clearedKey(K_PAL))).edited], [1, false]);

  const d = harness({ live: false });
  await d.run(one);
  check('14h dry run: nothing edited, nothing posted in the channel, one DM to Ron', [d.calls.update.length, d.calls.post.map((p) => [p.channel, 'thread_ts' in p, p.text.startsWith('[DRY RUN] Client attention: 1 alert in #ng-marktech-internal would be marked as cleared.')])], [0, [['URON', false, true]]]);
  check('14i dry run: its own key, so going live still marks the alert', [clearedKeysIn(d.store), clearedKeysIn(d.store, 'attention-cleared-dry:')], [[], [ca.clearedKey(K_PAL, { dry: true })]]);
  await d.run(one);
  check('14j dry run: the same alert is not listed twice', d.calls.post.length, 1);

  const e = harness();
  await e.run({ ...clone(FEED_CLEARED), items: [] });
  check('14k partial fleet: a reply per cleared member in the fleet thread, the fleet alert is not edited', [e.calls.post.filter((p) => p.thread_ts === '1764259200.000100').length, e.calls.update.some((u) => u.ts === '1764259200.000100')], [2, false]);
  await e.run({ ...fullFleet, items: [] });
  check('14l full fleet: the other two replies, then the fleet alert is edited once', [e.calls.post.filter((p) => p.thread_ts === '1764259200.000100').length, e.calls.update.filter((u) => u.ts === '1764259200.000100').length, e.store.has(ca.clearedKey(K_FLEET))], [4, 1, true]);
  check('14m nothing is ever posted at the channel top level', e.calls.post.every((p) => p.thread_ts), true);

  const e2 = harness();
  e2.state.failPost = /Licita/;
  await quiet(e2.run)({ ...fullFleet, items: [] });
  check('14l2 full fleet with one reply failing: the fleet alert waits for it', [e2.calls.post.filter((p) => p.thread_ts === '1764259200.000100').length, e2.calls.update.some((u) => u.ts === '1764259200.000100')], [3, false]);
  e2.state.failPost = null;
  await e2.run({ ...fullFleet, items: [] });
  check('14l3 and is edited on the run where the last reply lands', [e2.calls.post.filter((p) => p.thread_ts === '1764259200.000100').length, e2.calls.update.filter((u) => u.ts === '1764259200.000100').length], [4, 1]);

  const f = harness({ disabled: true });
  await f.run(one);
  check('14n the kill switch stops it before any read', [f.calls.reads, f.calls.update.length, f.calls.post.length], [0, 0, 0]);
  const g = harness();
  await g.run(FEED);
  check('14o a feed without `cleared` costs no read at all', [g.calls.reads, g.calls.history], [0, 0]);
  const h = harness({ rows: RECORDS.filter((r) => r.key !== K_PAL).concat([{ key: K_PAL, record: { ...RECORDS.find((r) => r.key === K_PAL).record, ts: '9.9' } }]) });
  h.messages.delete('9.9');
  await h.run(one);
  check('14p an alert that was deleted is not replied to, and is not tried again', [h.calls.update.length, h.calls.post.length, /no longer exists/.test(h.store.get(ca.clearedKey(K_PAL)))], [0, 0, true]);

  // Bundles, run for real against the stubs.
  const threadPosts = (h, ts) => h.calls.post.filter((p) => p.thread_ts === ts);
  const u = harness({ rows: UBU_RECORDS });
  await u.run(UBU_FEED);
  check('16a five alerts: five edits, one per alert', [u.calls.update.length, new Set(u.calls.update.map((c) => c.ts)).size, u.calls.update.every((c) => ca.validateCleared(c.text, { kind: 'edit' }).ok)], [5, 5, true]);
  check('16b and one reply, on the newest, naming the four earlier alerts', u.calls.post.map((p) => [p.thread_ts, p.text]), [[UBU_NEWEST.record.ts, REPLY_5]]);
  check('16c each alert has its own saved mark', clearedKeysIn(u.store), UBU_KEYS.map((k) => ca.clearedKey(k)).sort());
  await u.run(UBU_FEED);
  check('16d a second run edits and replies nothing more', [u.calls.update.length, u.calls.post.length], [5, 1]);

  const v = harness({ rows: UBU_RECORDS });
  v.state.failPost = /Ubuntu/;
  await quiet(v.run)(UBU_FEED);
  check('16e the reply fails: the newest stays unrecorded, the four older ones are recorded', [v.calls.update.length, v.calls.post.length, clearedKeysIn(v.store)], [5, 0, UBU_KEYS.slice(0, 4).map((k) => ca.clearedKey(k)).sort()]);
  v.state.failPost = null;
  await v.run(UBU_FEED);
  check('16f next run: only the reply is left, it still names the four, and nothing is edited twice', [v.calls.update.length, v.calls.post.map((p) => [p.thread_ts, p.text]), clearedKeysIn(v.store).length], [5, [[UBU_NEWEST.record.ts, REPLY_5]], 5]);

  const w = harness({ rows: UBU_RECORDS });
  w.state.failUpdateTs = UBU_RECORDS[1].record.ts;
  await quiet(w.run)(UBU_FEED);
  check('16g one older edit fails: the reply counts only the edits that landed', [w.calls.update.length, w.calls.post.map((p) => p.text), w.store.has(ca.clearedKey(UBU_KEYS[1]))], [4, [REPLY_5.replace('4 earlier alerts', '3 earlier alerts')], false]);
  w.state.failUpdateTs = null;
  await w.run(UBU_FEED);
  check('16h that alert is edited on the next run with no second reply', [w.calls.update.length, w.calls.post.length, clearedKeysIn(w.store).length], [5, 1, 5]);

  const x = harness({ rows: capRecords });
  await x.run(capFeed);
  const perThread = (h) => h.calls.post.reduce((m, p) => m.set(p.thread_ts, (m.get(p.thread_ts) || 0) + 1), new Map());
  check('16i twelve bundles of three: the first run does ten whole bundles', [x.calls.update.length, x.calls.post.length, clearedKeysIn(x.store).length], [30, 10, 30]);
  await x.run(capFeed);
  check('16j the second run does the last two; no client and signal ever got two replies', [x.calls.update.length, x.calls.post.length, [...perThread(x).values()].every((n) => n === 1), new Set(x.calls.post.map((p) => p.text.split('.')[0])).size], [36, 12, true, 12]);

  const y = harness({ live: false, rows: UBU_RECORDS });
  await y.run(UBU_FEED);
  const yDm = y.calls.post[0].text.split('\n');
  check('16k dry run: one DM, one line for the bundle with its count and the newest alert, nothing edited', [y.calls.update.length, y.calls.post.length, y.calls.post[0].channel, yDm[0], yDm.filter((l) => l.startsWith('• '))], [0, 1, 'URON',
    '[DRY RUN] Client attention: 5 alerts in #ng-marktech-internal would be marked as cleared. Nothing was edited or posted there.',
    [`• ${REPLY_5} Edits 5 alerts. <https://example.slack.com/p${UBU_NEWEST.record.ts}|See the newest alert>`]]);
  check('16l dry run: a dry key per alert, so the bundle is not listed twice and live still marks all five', [clearedKeysIn(y.store, 'attention-cleared-dry:').length, clearedKeysIn(y.store).length], [5, 0]);
  await y.run(UBU_FEED);
  check('16m dry run: no second DM', y.calls.post.length, 1);

  const z = harness({ rows: mixedLate });
  const actionOnly = { ...clone(FEED_CLEARED), items: [], cleared: [FEED_CLEARED.cleared[3]] };
  await z.run(actionOnly);
  const plainTs = mixedLate[mixedLate.length - 1].record.ts;
  check('16n fleet message plus plain alert: one reply, on the plain alert, none on the fleet message', [threadPosts(z, plainTs).length, threadPosts(z, '1764259200.000100').length, z.calls.update.map((c) => c.ts)], [1, 0, [plainTs]]);
  check('16o and the fleet member still gets its mark, so the fleet alert can close later', [z.store.has(ca.clearedKey(ACTION_FLEET)), z.store.has(ca.clearedKey('attention:c-action:campaign_stalled:p1'))], [true, true]);
  const z2 = harness({ rows: mixedLate });
  z2.state.failPost = /Action Coach/;
  await quiet(z2.run)(actionOnly);
  check('16p if that reply fails, the fleet member is not marked either', [z2.store.has(ca.clearedKey(ACTION_FLEET)), z2.store.has(ca.clearedKey('attention:c-action:campaign_stalled:p1'))], [false, false]);

  if (failures) { console.error(`\n${failures} failure(s)`); process.exit(1); }
  console.log('\nall checks passed');
})().catch((err) => { console.error(err); process.exit(1); });
