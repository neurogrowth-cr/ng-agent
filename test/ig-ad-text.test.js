// Rules test for Instagram ad leads recognized by the button text (lib/igAdText.js).
// Run:  node test/ig-ad-text.test.js
//
// Shapes copy the real ones (Meta creative, GHL conversation) with ids and
// people invented. The one real text here is our own ad's button.
const assert = require('assert');
const fs = require('fs');
const path = require('path');
const lib = require('../lib/igAdText');
const ads = require('../lib/adAttribution');

let failures = 0;
const pending = [];
function check(label, fn) {
  pending.push((async () => {
    try { await fn(); console.log(`ok   ${label}`); }
    catch (e) { failures++; console.error(`FAIL ${label}: ${e.message}`); }
  })());
}

const BUTTON = 'Buenas, podrían darme más información?';
const at = (min) => new Date(Date.parse('2026-11-05T15:00:00Z') + min * 60000).toISOString();
const inb = (...pairs) => pairs.map(([body, min], i) => ({ id: `m${i}`, direction: 'inbound', body, dateAdded: at(min) }));
const creative = (title) => ({ object_story_spec: { video_data: { page_welcome_message: JSON.stringify({ type: 'VISUAL_EDITOR', text_format: { message: { text: 'Hola', ice_breakers: [{ title, response: 'Claro! Cuénteme' }] } } }) } } });

check('opening with the button text matches, whatever the accents, case and punctuation', () => {
  assert.strictEqual(lib.openedWithButton(inb([BUTTON, 0]), [BUTTON]), 1);
  assert.strictEqual(lib.openedWithButton(inb(['buenas podrian darme mas informacion', 0]), [BUTTON]), 1);
  assert.strictEqual(lib.openedWithButton(inb(['', 0], [BUTTON, 0.2]), [BUTTON]), 2, 'an empty first message (the ad itself) before it');
  assert.strictEqual(lib.openedWithButton(inb(['Hola', 0], ['?', 1], [BUTTON, 2]), [BUTTON]), 3);
});
check('close is not enough', () => {
  assert.strictEqual(lib.openedWithButton(inb(['Buenas, podrían darme más información de precios?', 0]), [BUTTON]), 0, 'their own words');
  assert.strictEqual(lib.openedWithButton(inb(['Hola', 0], ['a', 1], ['b', 2], [BUTTON, 3]), [BUTTON]), 0, 'fourth message');
  assert.strictEqual(lib.openedWithButton(inb(['Hola', 0], [BUTTON, 11]), [BUTTON]), 0, 'eleven minutes later');
  assert.strictEqual(lib.openedWithButton(inb(['Hola', 0], [BUTTON, 895]), [BUTTON]), 0, 'had been writing for hours');
  assert.strictEqual(lib.openedWithButton([], [BUTTON]), 0);
  assert.strictEqual(lib.openedWithButton(inb([BUTTON, 0]), []), 0, 'no text known, nobody matches');
});
check('a button anyone could type is never used', () => {
  for (const t of ['Hola', 'Info', 'Hola, buenas tardes', 'Quiero más información', '']) assert.strictEqual(lib.isDistinctive(t), false, t);
  assert.strictEqual(lib.openedWithButton(inb(['Hola', 0]), ['Hola']), 0);
  assert.strictEqual(lib.isDistinctive(BUTTON), true);
});

check('Meta: only Instagram DM ads give texts, repeated texts count once', () => {
  const sets = [
    { destination_type: 'INSTAGRAM_DIRECT', ads: { data: [{ creative: creative(BUTTON) }, { creative: creative(BUTTON) }, { creative: { id: '1' } }] } },
    { destination_type: 'WHATSAPP', ads: { data: [{ creative: creative('Quiero hablar por WhatsApp ahora') }] } },
    { destination_type: 'INSTAGRAM_DIRECT' },
  ];
  assert.deepStrictEqual(lib.buttonTextsFromAdSets(sets), [BUTTON]);
  assert.deepStrictEqual(lib.buttonTextsFromAdSets([{ destination_type: 'INSTAGRAM_DIRECT', ads: { data: [{ creative: { a: 'ice_breakers not json' } }] } }]), []);
});
check('an edited ad adds its text and keeps the old one', () => {
  const next = 'Quiero saber cómo funciona';
  assert.deepStrictEqual(lib.mergeTexts([BUTTON], [next, 'buenas podrian darme mas informacion']), [BUTTON, next]);
  const setting = lib.parseTextsSetting(JSON.stringify({ texts: [BUTTON, next], readAt: at(0) }));
  assert.deepStrictEqual(setting, { texts: [BUTTON, next], ads: [], readAt: at(0) });
  for (const bad of [undefined, null, '', 'x', '{}']) assert.deepStrictEqual(lib.parseTextsSetting(bad), { texts: [], ads: [], readAt: null });
});
check('fetchAdSets reads every page', async () => {
  const seen = [];
  const meta = async (p, q) => {
    seen.push(q.after || null);
    return q.after ? { data: [{ destination_type: 'INSTAGRAM_DIRECT', ads: { data: [{ creative: creative(BUTTON) }] } }] }
      : { data: [], paging: { next: 'x', cursors: { after: 'c1' } } };
  };
  assert.deepStrictEqual(lib.buttonTextsFromAdSets(await lib.fetchAdSets({ meta, adAccountId: 'act_1' })), [BUTTON]);
  assert.deepStrictEqual(seen, [null, 'c1']);
});

const ig = { id: 'c1', source: null, attributionSource: { medium: 'instagram', sessionSource: 'Social media' }, customFields: [] };
check('who is left alone', () => {
  assert.strictEqual(lib.skipReason(ig), null);
  assert.strictEqual(lib.skipReason({ ...ig, attributionSource: { medium: 'instagram', adId: '23860' } }), 'has_ad');
  assert.strictEqual(lib.skipReason({ ...ig, source: 'LinkedIn Flywheel' }), 'source_taken');
  assert.strictEqual(lib.skipReason({ ...ig, source: 'Instagram Ads' }), 'already_marked');
  assert.strictEqual(lib.skipReason({ ...ig, attributionSource: { medium: 'whatsapp' } }), 'not_instagram');
  assert.strictEqual(lib.skipReason(null), 'no_contact');
});
check('the write: source, and the ad field only when empty, never an ad id', () => {
  assert.deepStrictEqual(lib.markBody(ig, 'F1'), { source: 'Instagram Ads', customFields: [{ id: 'F1', field_value: 'Anuncio de Instagram, no se sabe cuál' }] });
  assert.deepStrictEqual(lib.markBody({ ...ig, customFields: [{ id: 'F1', value: 'House ad | IG DM' }] }, 'F1'), { source: 'Instagram Ads' });
  assert.deepStrictEqual(lib.markBody(ig, null), { source: 'Instagram Ads' });
  assert.ok(!/\d{6,}/.test(JSON.stringify(lib.markBody(ig, 'F1'))));
});

function fakeGhl(messages, { pages = 1 } = {}) {
  const calls = [];
  return { calls, locationId: 'LOC', async ghl(method, p) {
    calls.push(`${method} ${p.split('?')[0]}`);
    if (p.startsWith('/conversations/search')) return { conversations: messages ? [{ id: 'v1' }] : [] };
    const page = Number((p.match(/lastMessageId=p(\d+)/) || [])[1] || 0);
    return { messages: { messages: page ? [] : messages, nextPage: page + 1 < pages, lastMessageId: `p${page + 1}` } };
  } };
}
check('recognize: verdicts, and only reads', async () => {
  const newestFirst = [{ id: 'o', direction: 'outbound', body: BUTTON, dateAdded: at(3) }, ...inb([BUTTON, 1]), { id: 'z', direction: 'inbound', body: '', dateAdded: at(0) }];
  const hit = fakeGhl(newestFirst);
  assert.deepStrictEqual(await lib.recognizeIgAdLead(hit, ig, [BUTTON]), { verdict: 'match', position: 2 });
  assert.ok(hit.calls.every((c) => c.startsWith('GET ')));
  assert.strictEqual((await lib.recognizeIgAdLead(fakeGhl([{ id: 'o', direction: 'outbound', body: BUTTON, dateAdded: at(0) }]), ig, [BUTTON])).verdict, 'no_message', 'our own message does not count');
  assert.strictEqual((await lib.recognizeIgAdLead(fakeGhl(inb(['Precio?', 0])), ig, [BUTTON])).verdict, 'other_opening');
  assert.strictEqual((await lib.recognizeIgAdLead(fakeGhl(null), ig, [BUTTON])).verdict, 'no_message');
  assert.strictEqual((await lib.recognizeIgAdLead(fakeGhl(inb([BUTTON, 0]), { pages: 99 }), ig, [BUTTON])).verdict, 'chat_too_long', 'opening not read, nothing concluded');
  const skipped = fakeGhl(inb([BUTTON, 0]));
  assert.strictEqual((await lib.recognizeIgAdLead(skipped, { ...ig, source: 'x' }, [BUTTON])).verdict, 'source_taken');
  assert.strictEqual(skipped.calls.length, 0, 'a skipped contact costs no request');
});

// ── Reports ─────────────────────────────────────────────────────────────────
const table = (rows) => { const q = { select: () => q, gte: () => q, lt: () => q, in: () => q, eq: () => q, then: (r) => Promise.resolve({ data: rows, error: null }).then(r) }; return q; };
const contacts = [
  { id: 'u1', firstName: 'Uno', dateAdded: '2026-10-05T10:00:00Z', source: 'Instagram Ads', attributionSource: { medium: 'instagram' }, tags: [] },
  { id: 'u2', firstName: 'Dos', dateAdded: '2026-10-06T10:00:00Z', source: 'Instagram Ads', attributionSource: { medium: 'instagram' }, tags: [] },
  { id: 'k1', firstName: 'Tres', dateAdded: '2026-10-06T10:00:00Z', source: 'Instagram Ads', attributionSource: { medium: 'instagram', adId: '111', utmContent: 'House ad' }, tags: [] },
  { id: 'o1', firstName: 'Cuatro', dateAdded: '2026-10-07T10:00:00Z', attributionSource: { medium: 'instagram' }, tags: [] },
];
const deps = {
  locationId: 'LOC', adAccountId: 'act_1', now: new Date('2026-10-28T12:00:00Z'), portal: { from: () => table([]) },
  async ghl(method, p) { if (p === '/contacts/search') return { contacts }; if (p.startsWith('/opportunities/search')) return { opportunities: [], meta: {} }; throw new Error(p); },
  async meta(p) { if (p === '/') return {}; return { data: [{ ad_id: '222', ad_name: 'Other ad', spend: '300' }] }; },
};
check('ad report: a row of their own, inside the ad totals, never looked up in Meta', async () => {
  const metaAsked = [];
  const meta = async (p, q) => { if (p === '/') metaAsked.push(q.ids); return deps.meta(p, q); };
  const out = await ads.gatherAdAttribution({ ...deps, meta }, ads.crMonthBounds('2026-10'));
  const row = out.rows.find((r) => r.adKey === lib.UNKNOWN_AD_KEY);
  assert.deepStrictEqual([row.leads, row.adId, row.adName], [2, null, 'Instagram ad (which one unknown)']);
  assert.strictEqual(out.rows.find((r) => r.adKey === '111').leads, 1, 'an ad GHL recorded wins over the mark');
  assert.strictEqual(out.totals.leads, 3);
  assert.strictEqual(out.totals.cpl, 100, '$300 over the 3 ad leads');
  assert.strictEqual(out.totals.organic.leads, 1);
  assert.deepStrictEqual(metaAsked, ['111']);
  assert.ok(!/CPL|spend/.test(ads.adLine(row)), 'no cost of its own');
  assert.strictEqual(ads.historyRows('2026-10', [row])[0].ad_id, null);
});
check('ad report: an ad set by hand wins over the mark', async () => {
  const out = await ads.gatherAdAttribution({ ...deps, manualAds: new Map([['u1', '222']]) }, ads.crMonthBounds('2026-10'));
  assert.strictEqual(out.rows.find((r) => r.adKey === lib.UNKNOWN_AD_KEY).leads, 1);
  assert.strictEqual(out.rows.find((r) => r.adKey === '222').leads, 1);
});
check('ad report: never a SCALE, a KILL or a new closer', () => {
  const row = { adKey: lib.UNKNOWN_AD_KEY, adName: lib.UNKNOWN_AD_NAME, leads: 9, booked: 4, held: 3, wins: 1, revenue: 5000, spend: 0 };
  const sk = ads.rankScaleKill([row]);
  assert.deepStrictEqual([sk.scale, sk.kill], [[], []]);
  assert.ok(!ads.monthDeltaLines([row], [{ ad_key: 'B', ad_name: 'B ad', wins: 0, booked: 1, spend: 10 }]).some((l) => l.includes('New closer')));
});

// ── Wiring in index.js ──────────────────────────────────────────────────────
const SRC = fs.readFileSync(path.join(__dirname, '..', 'index.js'), 'utf8');
const slice = (from, to) => { const i = SRC.indexOf(from); assert.ok(i > 0, from); return SRC.slice(i, SRC.indexOf(to, i)); };
check('intake checks the Instagram leads that carry no ad, after the drops', () => {
  const intake = slice('async function handleGHLWebhook', 'async function stampFirstTouchAd');
  const call = intake.indexOf("else if (contactId && leadChannelKey === 'instagram') markIgAdLeadAtIntake(ghlContact);");
  assert.ok(call > intake.indexOf('excludePersonalContact('), 'after the personal, client and webinar drops');
});
check('the sweep runs hourly and the liveness audit knows it', () => {
  assert.ok(SRC.includes("cron.schedule('25 * * * *', wrapCronJob('runIgAdTextSweep'"));
  assert.ok(/runIgAdTextSweep:\s+'25 \* \* \* \*'/.test(slice('const STATIC_CRON_SCHEDULES', '};')));
});
check('message text is never stored or logged', () => {
  const block = slice('// ─── INSTAGRAM ADS GHL DID NOT RECORD', '// ─── REVERSE-MIRROR');
  assert.ok(!/\.body\b|inbound/.test(block));
});

Promise.all(pending).then(() => {
  if (failures) { console.error(`\n${failures} failing`); process.exit(1); }
  console.log('\nall Instagram ad text checks passed');
});
