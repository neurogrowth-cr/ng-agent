#!/usr/bin/env node
// Marks past Instagram leads that came from one of our ads and that GHL left
// without the ad (lib/igAdText.js). New ones are marked by Max on his own.
//
//   node scripts/backfill-ig-ad-text.js                                  # dry run, 2026-10-01 to today
//   node scripts/backfill-ig-ad-text.js --since 2026-11-01 --until 2026-11-30
//   node scripts/backfill-ig-ad-text.js --out ids.txt                    # also save the matching ids
//   node scripts/backfill-ig-ad-text.js --write --expect 186             # mark them
//   node scripts/backfill-ig-ad-text.js --ad-by-video                    # dry run: which ad, for the ones marked
//   node scripts/backfill-ig-ad-text.js --ad-by-video --write --expect 134
//
// --ad-by-video looks only at contacts already marked that still say "not known
// which", and writes that one field when the chat's video says which ad
// (lib/igAdVideo.js).
// --write needs --expect N, the count somebody approved from a dry run, and
// writes nothing when the count found differs or a chat could not be read.
// --limit N marks only the first N of them, for a first look at real contacts.
// Writes the contact source, only when empty, and "Anuncio de origen", only when
// empty. Prints ids and counts, never names or message text (this repo is public).
//
// Needs GHL_API_KEY, GHL_LOCATION_ID, META_ACCESS_TOKEN, META_AD_ACCOUNT_ID.

try { require('dotenv').config(); } catch { /* env may already be set */ }
const fs = require('fs');
const lib = require('../lib/igAdText');
const video = require('../lib/igAdVideo');
const { AD_FIELD_NAME } = require('../lib/firstTouchAd');

const args = process.argv.slice(2);
const opt = (name, fallback = null) => { const i = args.indexOf(`--${name}`); return i >= 0 ? args[i + 1] : fallback; };
const WRITE = args.includes('--write');
const BY_VIDEO = args.includes('--ad-by-video');
const EXPECT = opt('expect') == null ? null : Number(opt('expect'));
const LIMIT = opt('limit') == null ? Infinity : Number(opt('limit'));
const SINCE = opt('since', '2026-10-01');
const UNTIL = opt('until', new Date().toISOString().slice(0, 10));
const LOC = process.env.GHL_LOCATION_ID;
const HEADERS = { 'Authorization': `Bearer ${process.env.GHL_API_KEY}`, 'Version': '2021-07-28', 'Content-Type': 'application/json' };
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// 8 requests a second at most: GHL allows 100 per 10 s and Max shares them.
let nextAt = 0;
async function ghl(method, p, body) {
  for (let attempt = 0; ; attempt++) {
    nextAt = Math.max(nextAt + 125, Date.now());
    await sleep(nextAt - Date.now());
    const res = await fetch(`https://services.leadconnectorhq.com${p}`, { method, headers: HEADERS, body: body ? JSON.stringify(body) : undefined });
    if ((res.status === 429 || res.status >= 500) && attempt < 4) { await sleep(2000 * (attempt + 1)); continue; }
    if (!res.ok) throw new Error(`${method} ${p.split('?')[0]} → ${res.status}`);
    return res.json();
  }
}
async function meta(p, query) {
  const qs = new URLSearchParams({ ...query, access_token: process.env.META_ACCESS_TOKEN });
  const json = await (await fetch(`https://graph.facebook.com/v19.0${p}?${qs}`)).json();
  if (json.error) throw new Error(json.error.message);
  return json;
}

async function contactsBetween(since, until) {
  const out = []; let searchAfter;
  for (;;) {
    const page = await ghl('POST', '/contacts/search', {
      locationId: LOC, pageLimit: 100, sort: [{ field: 'dateAdded', direction: 'asc' }],
      filters: [{ field: 'dateAdded', operator: 'range', value: { gte: `${since}T00:00:00Z`, lte: `${until}T23:59:59Z` } }],
      ...(searchAfter ? { searchAfter } : {}),
    });
    const list = page.contacts || [];
    out.push(...list);
    searchAfter = list.length ? list[list.length - 1].searchAfter : null;
    if (list.length < 100 || !searchAfter) return out;
  }
}
async function inParallel(items, n, fn) {
  const q = [...items];
  await Promise.all(Array.from({ length: n }, async () => { while (q.length) await fn(q.shift()); }));
}

async function main() {
  if (!process.env.GHL_API_KEY || !LOC) throw new Error('GHL_API_KEY and GHL_LOCATION_ID are required');
  if (WRITE && !Number.isInteger(EXPECT)) throw new Error('--write needs --expect <count approved from a dry run>');
  const adSets = await lib.fetchAdSets({ meta, adAccountId: process.env.META_AD_ACCOUNT_ID });
  const texts = lib.buttonTextsFromAdSets(adSets);
  if (!texts.length) throw new Error('Meta shows no button text on any Instagram DM ad, nothing to compare with');
  console.log(`button texts read from Meta: ${texts.length}`);
  const field = ((await ghl('GET', `/locations/${LOC}/customFields`)).customFields || [])
    .find((f) => String(f.name || '').trim().toLowerCase() === AD_FIELD_NAME.toLowerCase());
  if (!field) throw new Error(`GHL custom field "${AD_FIELD_NAME}" does not exist, nothing written`);
  const ads = BY_VIDEO ? await video.readAdVideos({ meta }, adSets, []) : [];
  for (const a of ads) console.log(`ad ${a.id} "${a.name}": ${Object.values(a.videos).join(', ') || 'no video'} seconds, launched ${a.launched}`);

  const contacts = await contactsBetween(SINCE, UNTIL);
  const verdicts = {}; const matches = []; const adOf = new Map(); const byAd = {};
  await inParallel(contacts, 10, async (c) => {
    let v;
    try {
      const deps = { ghl, locationId: LOC };
      const r = BY_VIDEO ? await lib.adFromChat(deps, c, { texts, ads }, field.id) : await lib.recognizeIgAdLead(deps, c, texts);
      v = r.verdict;
      if (r.ad) { adOf.set(c.id, r.ad); byAd[r.ad.name] = (byAd[r.ad.name] || 0) + 1; }
    } catch (e) { v = 'error'; console.error(`FAILED ${c.id}: ${e.message}`); }
    verdicts[v] = (verdicts[v] || 0) + 1;
    if (v === (BY_VIDEO ? 'named' : 'match')) matches.push(c);
  });
  matches.sort((a, b) => a.dateAdded.localeCompare(b.dateAdded));
  const byMonth = {};
  for (const c of matches) byMonth[c.dateAdded.slice(0, 7)] = (byMonth[c.dateAdded.slice(0, 7)] || 0) + 1;
  console.log(`${SINCE} to ${UNTIL}: ${contacts.length} contacts`, JSON.stringify(verdicts));
  console.log(`MATCHES ${matches.length}`, JSON.stringify(byMonth), BY_VIDEO ? JSON.stringify(byAd) : '');
  if (opt('out')) fs.writeFileSync(opt('out'), matches.map((c) => [c.id, adOf.has(c.id) ? adOf.get(c.id).id : ''].join(' ').trim()).join('\n') + '\n');
  if (!WRITE) { console.log('DRY RUN, nothing written'); return; }

  if (verdicts.error) throw new Error(`${verdicts.error} chats could not be read, nothing written`);
  if (matches.length !== EXPECT) throw new Error(`found ${matches.length}, approved ${EXPECT}: nothing written`);
  const counts = { written: 0, skipped: 0, failed: 0 };
  await inParallel(matches.slice(0, LIMIT), 4, async (c) => {
    try {
      const now = (await ghl('GET', `/contacts/${c.id}`)).contact; // somebody may have filled it since
      const skip = BY_VIDEO ? (lib.awaitsAd(now, field.id) ? null : 'not_waiting') : lib.skipReason(now);
      if (skip) { counts.skipped++; console.log(`skipped ${c.id}: ${skip}`); return; }
      const ad = adOf.get(c.id);
      await ghl('PUT', `/contacts/${c.id}`, BY_VIDEO ? { customFields: [{ id: field.id, field_value: video.deducedFieldValue(ad) }] } : lib.markBody(now, field.id));
      const after = (await ghl('GET', `/contacts/${c.id}`)).contact;
      const done = BY_VIDEO ? (lib.igAdFromVideo(after) || {}).adId === ad.id : lib.isMarked(after);
      if (!done) throw new Error('GHL answered ok but the contact did not change');
      counts.written++; console.log(BY_VIDEO ? `named ${c.id}: ${ad.name}` : `marked ${c.id}`);
    } catch (e) { counts.failed++; console.error(`FAILED ${c.id}: ${e.message}`); }
  });
  console.log('WRITE', JSON.stringify(counts));
  if (counts.failed) process.exitCode = 1;
}

main().catch((e) => { console.error(e.message); process.exit(1); });
