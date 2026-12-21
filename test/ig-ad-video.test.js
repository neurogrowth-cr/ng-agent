// Rules test for the Instagram ad named by the chat's video (lib/igAdVideo.js,
// `adFromChat` in lib/igAdText.js).
// Run:  node test/ig-ad-video.test.js
//
// Shapes copy the real ones (Meta creative, GHL message, MP4 header) with ids
// and people invented.
const assert = require('assert');
const fs = require('fs');
const path = require('path');
const video = require('../lib/igAdVideo');
const text = require('../lib/igAdText');
const report = require('../lib/adAttribution');

let failures = 0;
const pending = [];
function check(label, fn) {
  pending.push((async () => {
    try { await fn(); console.log(`ok   ${label}`); }
    catch (e) { failures++; console.error(`FAIL ${label}: ${e.message}`); }
  })());
}

const HOUSE = { id: '111', name: "House ad Ron's", launched: '2026-10-02T01:28:36.000Z', videos: { v1: 60.534, v2: 60.534 }, unseen: false };
const RECAP = { id: '222', name: 'Recap Ad', launched: '2026-10-13T03:17:44.000Z', videos: { v3: 107.9 }, unseen: false };
const FIRST = { id: '333', name: 'First ad', launched: '2026-10-02T01:52:03.000Z', videos: { v4: 66.133 }, unseen: false };
const ADS = [HOUSE, RECAP, FIRST];

// ── Which ad has this length ────────────────────────────────────────────────
const ids = (seconds, ads) => video.adsByLength(seconds, ads).map((a) => a.id);
check('the ads whose video has this length', () => {
  assert.deepStrictEqual(ids(60.65, ADS), ['111'], 'the real difference, 0.12 s');
  assert.deepStrictEqual(ids(66.24, ADS), ['333']);
  assert.deepStrictEqual(ids(108, ADS), ['222']);
  for (const s of [61.3, 62.5, 30]) assert.deepStrictEqual(ids(s, ADS), [], `${s} s is another video`);
  assert.deepStrictEqual(ids(60.65, [...ADS, { ...HOUSE, id: '555' }]), ['111', '555'], 'the same video in two ads');
  for (const none of [[], null, undefined]) assert.deepStrictEqual(ids(60.5, none), []);
});
check('an ad whose length is not known is never the answer, and does not stop the others', () => {
  const noLength = { id: '444', name: 'New ad', videos: { v5: null }, unseen: false };
  const unseen = { id: '445', name: 'Hidden ad', videos: {}, unseen: true };
  const photo = { id: '446', name: 'Photo ad', videos: {}, unseen: false };
  assert.deepStrictEqual(ids(60.65, [...ADS, noLength, unseen, photo]), ['111']);
  assert.deepStrictEqual(ids(0.2, [noLength]), []);
  assert.deepStrictEqual(video.adsWithoutLength([...ADS, noLength, unseen, photo]).map((a) => a.name), ['New ad', 'Hidden ad']);
});

// ── Two ads fit: the closest in time to the reply (Ron, 2026-12-21) ─────────
const REPLY = Date.parse('2026-11-05T15:00:00Z');
const pick = (...found) => { const a = video.closestAd(found.map(([ad, sec]) => ({ ad, at: REPLY + sec * 1000 })), REPLY); return a && a.id; };
check('two videos in the chat: the one closest to the reply, before or after it', () => {
  assert.strictEqual(pick([HOUSE, -300], [RECAP, 5]), '222');
  assert.strictEqual(pick([RECAP, 5], [HOUSE, -300]), '222', 'the order does not matter');
  assert.strictEqual(pick([HOUSE, -5], [RECAP, 300]), '111', 'closest, not last');
  assert.strictEqual(pick([RECAP, 60], [HOUSE, 60]), '222', 'same moment: launched closest to the reply');
  assert.strictEqual(pick(), null);
});
check('the same video in two ads: already running, then launched closest to the reply', () => {
  const twin = (id, launched) => ({ ...HOUSE, id, launched });
  const [old, recent, later] = [twin('901', '2026-09-01T00:00:00.000Z'), twin('902', '2026-11-01T00:00:00.000Z'), twin('900', '2026-11-05T15:00:01.000Z')];
  assert.strictEqual(pick([old, 1], [recent, 1], [later, 1]), '902');
  assert.strictEqual(pick([later, 1], [recent, 1], [old, 1]), '902');
  assert.strictEqual(pick([later, 1], [old, 1]), '901', 'one launched a second after the reply does not count');
  assert.strictEqual(pick([old, 1], [twin('950', null), 1]), '901', 'a launch we do not know loses');
  assert.strictEqual(pick([twin('9', recent.launched), 1], [twin('10', recent.launched), 1]), '10', 'launched together: the newer one');
  assert.strictEqual(pick([twin('10', recent.launched), 1], [twin('9', recent.launched), 1]), '10');
});

// ── Reading the ads from Meta ───────────────────────────────────────────────
const set = (...ads) => ({ destination_type: 'INSTAGRAM_DIRECT', start_time: '2026-10-12T20:17:43-0700', ads: { data: ads } });
const START = '2026-10-13T03:17:43.000Z';
check('ads: every video of the creative, only Instagram DM ads', () => {
  const sets = [
    set({ id: 1, name: ' A ', created_time: '2026-10-12T20:18:00-0700', creative: { video_id: 'v1', object_story_spec: { video_data: { video_id: 'v2', image_hash: 'x' } } } },
      { id: 2, name: 'B', created_time: '2026-10-01T00:00:00-0700', creative: { image_hash: 'h' } }, { id: 3, name: 'C', creative: { id: '9' } }, { id: 4, name: 'D' }),
    { destination_type: 'WHATSAPP', ads: { data: [{ id: 5, name: 'E', creative: { video_id: 'v9' } }] } },
    { destination_type: 'INSTAGRAM_DIRECT' },
  ];
  assert.deepStrictEqual(video.adsFromAdSets(sets), [
    { id: '1', name: 'A', launched: '2026-10-13T03:18:00.000Z', videoIds: ['v1', 'v2'] }, { id: '2', name: 'B', launched: START, videoIds: [] },
    { id: '3', name: 'C', launched: START, videoIds: null }, { id: '4', name: 'D', launched: START, videoIds: null },
  ]);
  assert.strictEqual(video.adsFromAdSets([{ ...sets[0], start_time: undefined }])[2].launched, null);
});
check('lengths: asked once, a missing one is asked again, an old ad stays', async () => {
  const asked = [];
  const meta = (answers) => async (p) => { asked.push(p); if (!(p in answers)) throw new Error('not readable'); return { length: answers[p] }; };
  const sets = [set({ id: 1, name: 'A', creative: { video_id: 'a1' } }, { id: 2, name: 'B', creative: { video_id: 'b1' } })];
  const old = [{ id: '9', name: 'Archived', videos: { z: 20 }, unseen: false }];
  const one = await video.readAdVideos({ meta: meta({ '/a1': 60.5 }) }, sets, old);
  assert.deepStrictEqual(one, [old[0], { id: '1', name: 'A', launched: START, videos: { a1: 60.5 }, unseen: false }, { id: '2', name: 'B', launched: START, videos: { b1: null }, unseen: false }]);
  assert.deepStrictEqual(asked.splice(0), ['/a1', '/b1']);
  const saved = video.parseAds(JSON.parse(JSON.stringify(one)));
  const edited = [set({ id: 1, name: 'A2', creative: { video_id: 'a2' } }, { id: 2, name: 'B', creative: { video_id: 'b1' } })];
  const two = await video.readAdVideos({ meta: meta({ '/a2': 45, '/b1': 90 }) }, edited, saved);
  assert.deepStrictEqual(asked, ['/a2', '/b1']);
  assert.deepStrictEqual(two.slice(1), [{ id: '1', name: 'A2', launched: START, videos: { a1: 60.5, a2: 45 }, unseen: false }, { id: '2', name: 'B', launched: START, videos: { b1: 90 }, unseen: false }]);
});
check('a setting written before this, or broken, gives no ads', () => {
  for (const bad of [undefined, null, 'x', {}, [null], [{ id: 'x', name: 'A', videos: {} }], [{ id: '1', name: 'A' }]]) assert.deepStrictEqual(video.parseAds(bad), []);
  assert.deepStrictEqual(text.parseTextsSetting(JSON.stringify({ texts: [], readAt: 'r' })), { texts: [], ads: [], readAt: 'r' });
});

// ── Length of an MP4 ────────────────────────────────────────────────────────
const u32 = (n) => { const b = Buffer.alloc(4); b.writeUInt32BE(n); return b; };
const u64 = (n) => { const b = Buffer.alloc(8); b.writeBigUInt64BE(BigInt(n)); return b; };
const box = (type, ...body) => { const d = Buffer.concat(body); return Buffer.concat([u32(d.length + 8), Buffer.from(type), d]); };
const mvhd = (scale, units, long) => box('mvhd', Buffer.from([long ? 1 : 0, 0, 0, 0]), ...(long ? [u64(1), u64(1), u32(scale), u64(units)] : [u32(1), u32(1), u32(scale), u32(units)]), Buffer.alloc(80));
const ftyp = box('ftyp', Buffer.from('isomiso2'), Buffer.alloc(8));
const mp4 = (seconds, { last = false, long = false } = {}) => {
  const moov = box('moov', mvhd(1000, Math.round(seconds * 1000), long)); const mdat = box('mdat', Buffer.alloc(5000));
  return Buffer.concat(last ? [ftyp, box('free'), mdat, moov] : [ftyp, moov, mdat]);
};
const reader = (file) => async (start, length) => (start >= file.length ? null : file.subarray(start, start + length));
check('mp4: header first or last, short or long numbers', async () => {
  assert.strictEqual(await video.mp4Seconds(reader(mp4(60.5))), 60.5);
  assert.strictEqual(await video.mp4Seconds(reader(mp4(107.9, { last: true }))), 107.9);
  assert.strictEqual(await video.mp4Seconds(reader(mp4(66.1, { long: true }))), 66.1);
  const big = Buffer.concat([ftyp, u32(1), Buffer.from('mdat'), u64(16 + 100), Buffer.alloc(100), box('moov', mvhd(600, 1200))]);
  assert.strictEqual(await video.mp4Seconds(reader(big)), 2, 'a box with a 64-bit size');
});
check('mp4: anything else has no length, and never loops', async () => {
  for (const f of [Buffer.alloc(0), Buffer.alloc(400), Buffer.from('\xff\xd8\xff photo photo photo photo'), Buffer.concat([ftyp, box('mdat', Buffer.alloc(300))]),
    Buffer.concat([ftyp, box('moov', box('trak', Buffer.alloc(300)))]), Buffer.concat([ftyp, box('moov', mvhd(0, 5))])]) {
    assert.strictEqual(await video.mp4Seconds(reader(f)), null);
  }
});

// ── The chat ────────────────────────────────────────────────────────────────
const BUTTON = 'Buenas, podrían darme más información?';
const at = (min) => new Date(Date.parse('2026-11-05T15:00:00Z') + min * 60000).toISOString();
const msg = (id, min, body, ...attachments) => ({ id, direction: 'inbound', body, dateAdded: at(min), attachments });
const S = 'https://static-assets.internal.usercontent.site/c/';
const files = { [`${S}house.mp4`]: mp4(60.53), [`${S}recap.mp4`]: mp4(107.95, { last: true }), [`${S}cat.mp4`]: mp4(12), [`${S}photo.jpg`]: Buffer.from('\xff\xd8\xff photo photo photo photo'), 'https://signed.example.com/f?x=1': mp4(66.1) };
function world(messages) {
  const calls = [];
  return {
    calls, locationId: 'LOC',
    async ghl(method, p) {
      calls.push(`${method} ${p.split('?')[0]}`);
      if (p.startsWith('/conversations/search')) return { conversations: [{ id: 'c' }] };
      if (p.startsWith('/files/d/')) return { url: 'https://signed.example.com/f?x=1', size: 5 };
      return { messages: { messages, nextPage: false } };
    },
    async fetchFile(url, { headers }) {
      calls.push(`FILE ${url}`);
      if (!files[url]) return { status: 404 };
      const [, a, b] = headers.Range.match(/bytes=(\d+)-(\d+)/).map(Number);
      const part = files[url].subarray(a, b + 1);
      return part.length ? { status: 206, arrayBuffer: async () => part } : { status: 416 };
    },
  };
}
const marked = { id: 'p1', source: 'Instagram Ads', attributionSource: { medium: 'instagram' }, customFields: [{ id: 'F', value: 'Anuncio de Instagram, no se sabe cuál' }] };
const run = (messages, { contact = marked, ads = ADS } = {}) => { const w = world(messages); return text.adFromChat(w, contact, { texts: [BUTTON], ads }, 'F').then((r) => ({ ...r, w })); };
check('button text and the ad\'s video: the ad is named, only reads', async () => {
  const a = await run([msg('1', 0, '', `${S}house.mp4`), msg('2', 0.1, BUTTON)]);
  assert.deepStrictEqual([a.verdict, a.ad.id], ['named', '111']);
  assert.ok(a.w.calls.every((c) => /^(GET|FILE) /.test(c)));
  assert.strictEqual((await run([msg('1', 0, BUTTON, `${S}recap.mp4`)])).ad.id, '222', 'on the same message');
  assert.strictEqual((await run([msg('1', 0, BUTTON), msg('2', 1, '', 'https://services.leadconnectorhq.com/files/d/abc')])).ad.id, '333', 'a file behind a GHL address');
  assert.strictEqual((await run([msg('1', 0, BUTTON, `${S}house.mp4`), msg('2', 1, '', `${S}cat.mp4`)])).ad.id, '111', 'their own video next to it');
});
check('the video without the button text names nobody', async () => {
  const r = await run([msg('1', 0, 'Hola, vi su video', `${S}house.mp4`)]);
  assert.deepStrictEqual([r.verdict, r.ad], ['other_opening', undefined]);
  assert.ok(!r.w.calls.some((c) => c.startsWith('FILE')));
});
check('no ad when the chat does not say one', async () => {
  const v = async (messages, o) => { const r = await run(messages, o); assert.strictEqual(r.ad, undefined); return r.verdict; };
  assert.strictEqual(await v([msg('1', 0, BUTTON)]), 'no_video');
  assert.strictEqual(await v([msg('1', 0, BUTTON, `${S}photo.jpg`)]), 'no_video');
  assert.strictEqual(await v([msg('1', 0, BUTTON, `${S}cat.mp4`)]), 'other_video');
  assert.strictEqual(await v([msg('1', 0, BUTTON, `${S}gone.mp4`)]), 'video_not_read');
  assert.strictEqual(await v([msg('1', 0, BUTTON), msg('2', 11, '', `${S}house.mp4`)]), 'no_video', 'eleven minutes later');
  assert.strictEqual(await v([msg('1', 0, BUTTON), msg('2', 1, 'a'), msg('3', 2, 'b'), msg('4', 3, '', `${S}house.mp4`)]), 'no_video', 'fourth message');
  assert.strictEqual(await v([msg('1', 0, BUTTON, 'https://lookaside.fbsbx.com/ig_messaging_cdn/?asset_id=1')]), 'no_video', 'a reel they shared');
  assert.strictEqual(await v([msg('1', 0, BUTTON, `${S}house.mp4`)], { ads: [] }), 'other_video');
  assert.strictEqual(await v([msg('1', 0, BUTTON, `${S}cat.mp4`)], { ads: [...ADS, { id: '9', name: 'New ad', videos: { v: null }, unseen: false }] }), 'ad_length_unknown');
});
check('two ads in one opening: measured from the button text, not from the first message', async () => {
  const two = [msg('1', 0, '', `${S}house.mp4`), msg('2', 5, BUTTON), msg('3', 6, '', `${S}recap.mp4`)];
  assert.strictEqual((await run(two)).ad.id, '222');
  assert.strictEqual((await run([msg('1', 0, '', `${S}recap.mp4`), msg('2', 1, BUTTON), msg('3', 6, '', `${S}house.mp4`)])).ad.id, '222');
  assert.strictEqual((await run([msg('1', 0, BUTTON, `${S}house.mp4`, `${S}recap.mp4`)])).ad.id, '222', 'same message: launched closest to the reply');
  const twin = { ...HOUSE, id: '9', name: 'House again', launched: '2026-11-04T00:00:00.000Z' };
  assert.strictEqual((await run([msg('1', 0, BUTTON, `${S}house.mp4`)], { ads: [twin, ...ADS] })).ad.id, '9');
  assert.strictEqual((await run([msg('1', 0, BUTTON, `${S}house.mp4`)], { ads: [{ ...twin, launched: '2026-11-06T00:00:00.000Z' }, ...ADS] })).ad.id, '111');
});
check('the launch dates are asked to Meta', async () => {
  let fields;
  await text.fetchAdSets({ adAccountId: 'act_1', meta: async (p, q) => { fields = q.fields; return { data: [] }; } });
  assert.ok(/^destination_type,start_time,ads\.limit\(100\)\{id,name,created_time,creative\{/.test(fields), fields);
});
check('only "not known which" is replaced', async () => {
  const opening = [msg('1', 0, BUTTON, `${S}house.mp4`)];
  const value = (v) => ({ ...marked, customFields: [{ id: 'F', value: v }] });
  for (const contact of [
    value('House ad | IG DM | Set'), value(video.deducedFieldValue(RECAP)), value(''), { ...marked, customFields: [] },
    { ...marked, source: 'LinkedIn' }, { ...marked, source: null }, { ...marked, attributionSource: { medium: 'instagram', adId: '7' } }, null,
  ]) {
    const r = await run(opening, { contact });
    assert.strictEqual(r.verdict, 'not_waiting');
    assert.strictEqual(r.w.calls.length, 0);
  }
});

// ── The value and the reports ───────────────────────────────────────────────
check('the value says it was deduced and reads back', () => {
  const v = video.deducedFieldValue(HOUSE);
  assert.strictEqual(v, "House ad Ron's (deducido por el video del chat, anuncio 111)");
  const c = { ...marked, customFields: [{ id: 'other', value: 3 }, { id: 'F', value: v }] };
  assert.deepStrictEqual(text.igAdFromVideo(c), { adId: '111', adName: "House ad Ron's", campaign: null, adSet: null, deduced: true });
  assert.strictEqual(text.isUnknownIgAd(c), false);
  assert.strictEqual(text.isUnknownIgAd(marked), true);
  assert.strictEqual(text.igAdFromVideo(marked), null);
  assert.strictEqual(text.igAdFromVideo({ ...c, attributionSource: { adId: '7' } }), null, 'GHL recorded an ad: that one counts');
  assert.strictEqual(text.igAdFromVideo({ ...c, source: 'LinkedIn' }), null);
  assert.strictEqual(video.deducedAd({ customFields: [{ id: 'F', value: 'House ad | IG DM | Set' }] }), null, 'what GHL recorded never reads as deduced');
});
const table = (rows) => { const q = { select: () => q, gte: () => q, lt: () => q, in: () => q, eq: () => q, then: (r) => Promise.resolve({ data: rows, error: null }).then(r) }; return q; };
const lead = (id, extra) => ({ id, firstName: id, dateAdded: '2026-10-05T10:00:00Z', source: 'Instagram Ads', attributionSource: { medium: 'instagram' }, tags: [], customFields: [], ...extra });
const named = { customFields: [{ id: 'F', value: video.deducedFieldValue(HOUSE) }] };
const deps = {
  locationId: 'LOC', adAccountId: 'act_1', now: new Date('2026-10-28T12:00:00Z'), portal: { from: () => table([]) },
  async ghl(method, p) {
    if (p === '/contacts/search') return { contacts: [lead('v1', named), lead('v2', named), lead('u1', { customFields: marked.customFields }), lead('k1', { attributionSource: { medium: 'instagram', adId: '111', utmContent: 'House ad' } })] };
    if (p.includes('status=won')) return { opportunities: [{ contactId: 'v1', pipelineId: 'KH1IQuaN8aNB1lfRpvP4', monetaryValue: 100, name: 'V', lastStatusChangeAt: '2026-10-20T10:00:00Z' }], meta: {} };
    throw new Error(p);
  },
  async meta(p) { return p === '/' ? {} : { data: [{ ad_id: '111', ad_name: 'House ad new name', campaign_name: 'IG DM', spend: '300' }] }; },
};
check('ad report: they count on the ad, and the row says how many were deduced', async () => {
  const out = await report.gatherAdAttribution(deps, report.crMonthBounds('2026-10'));
  const row = out.rows.find((r) => r.adKey === '111');
  assert.deepStrictEqual([row.leads, row.deducedLeads, row.wins, row.adName, row.cpl], [3, 2, 1, 'House ad new name', 100]);
  assert.strictEqual(out.rows.find((r) => r.adKey === text.UNKNOWN_AD_KEY).leads, 1);
  assert.ok(report.adLine(row).includes("3 leads (2 deduced from the chat's video)"));
  assert.ok(report.formatWins(out.wins)[0].includes("House ad new name (IG DM) [ad deduced from the chat's video]"));
  const only = await report.gatherAdAttribution({ ...deps, manualAds: new Map([['v1', '222']]) }, report.crMonthBounds('2026-10'));
  assert.strictEqual(only.rows.find((r) => r.adKey === '111').deducedLeads, 1, 'an ad set by hand wins');
  assert.ok(!/deduced/.test(report.adLine({ ...row, deducedLeads: 0 })));
});

// ── Wiring in index.js ──────────────────────────────────────────────────────
const SRC = fs.readFileSync(path.join(__dirname, '..', 'index.js'), 'utf8');
const slice = (from, to) => { const i = SRC.indexOf(from); assert.ok(i > 0, from); return SRC.slice(i, SRC.indexOf(to, i)); };
check('the write touches the one field, and only the sweep names an ad', () => {
  const fn = slice('async function nameIgAdLead', '\n}\n');
  assert.ok(fn.includes("deps.ghl('PUT', `/contacts/${contactId}`, { customFields: [{ id: field.id, field_value: value }] })"));
  assert.strictEqual(fn.match(/'PUT'/g).length, 1);
  assert.strictEqual(SRC.match(/nameIgAdLead\(/g).length, 2, 'defined once, called once');
  assert.ok(slice('async function runIgAdTextSweep', '\n}\n').includes('if (ads && (verdict ==='));
});
check('Meta not read this hour: no ads, so nobody is named from an old list', () => {
  assert.ok(slice('async function refreshIgAdTexts', '\n}\n').includes('return { ...known, ads: null };'));
});

Promise.all(pending).then(() => {
  if (failures) { console.error(`\n${failures} failing`); process.exit(1); }
  console.log('\nall Instagram ad video checks passed');
});
