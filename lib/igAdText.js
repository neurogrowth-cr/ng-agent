// Instagram ad leads GHL left without an ad, recognized by how they opened the
// chat (Ron, 2026-12-20).
//
// Why: a person who taps the button of an Instagram DM ad opens the chat with
// the button's exact text. GHL keeps the ad behind that chat only about half
// of the time (2026-10-01 to 2026-12-20: 185 with the ad, 186 without it but
// opened with the button text), and the other half read as organic everywhere.
//
// What it says and what it does not: the text proves the person came from one
// of our Instagram DM ads, never which one, because the ads share the text. So
// the mark is "an Instagram ad, not known which". The ad's own video, when the
// chat opens with it, may then say which (lib/igAdVideo.js, `adFromChat`); that
// value says it was deduced. An exact ad, from GHL or set by hand, always wins.
//
// The mark is the contact's `source` ("Instagram Ads"), written only when it
// is empty: the dash's Channels screen reads it, and GHL keeps it when the
// person books later (it writes the calendar name only over an empty source).
//
// The button texts come from Meta and every text seen is kept in one
// agent_knowledge row, so editing an ad needs no change here and older chats
// still match. Message text is read to compare and never stored or logged.
//
// Pure helpers at the top; `recognizeIgAdLead` and `fetchAdSets` do the
// I/O through injected clients, so index.js and scripts/ share one path.
// Tested by test/ig-ad-text.test.js.

'use strict';

const { firstTouchAd, hasAdField } = require('./firstTouchAd');
const { deducedAd, deduceAd, parseAds } = require('./igAdVideo');

const IG_AD_SOURCE = 'Instagram Ads';
const IG_AD_FIELD_VALUE = 'Anuncio de Instagram, no se sabe cuál';
// Row of the ad reports for these people. Not a Meta id on purpose.
const UNKNOWN_AD_KEY = 'ig-ad-unknown';
const UNKNOWN_AD_NAME = 'Instagram ad (which one unknown)';
const TEXTS_KEY = 'ig-ad-texts';

// The button text lands as the first or second message, seconds apart. Three
// messages and ten minutes cover all 186; the three people it leaves out had
// been writing to us for hours or weeks before they tapped the ad.
const MAX_POSITION = 3;
const MAX_MINUTES = 10;
const MAX_TEXTS = 30;

function normalizeText(t) {
  return String(t || '').normalize('NFD').replace(/[\u0300-\u036f]/g, '').toLowerCase()
    .replace(/[^a-z0-9]+/g, ' ').trim();
}

// A button that says "Hola" or "Quiero más información" proves nothing: people
// open like that on their own. Under four words it is never used.
function isDistinctive(text) { return normalizeText(text).split(' ').length >= 4; }

// Button texts (`ice_breakers[].title`) of the ads that open an Instagram DM.
// Meta nests them as a JSON string inside the creative, at a path that changes
// with the ad format, so this walks the creative instead of naming the path.
function buttonTextsFromAdSets(adSets) {
  const out = [];
  const walk = (o) => {
    if (typeof o === 'string') {
      if (!o.includes('ice_breakers')) return;
      try { walk(JSON.parse(o)); } catch (_) { /* not JSON: nothing to read */ }
      return;
    }
    if (Array.isArray(o)) { o.forEach(walk); return; }
    if (!o || typeof o !== 'object') return;
    for (const [k, v] of Object.entries(o)) {
      if (k === 'ice_breakers' && Array.isArray(v)) out.push(...v.map((b) => b && b.title).filter((t) => typeof t === 'string'));
      else walk(v);
    }
  };
  for (const s of adSets || []) {
    if (!s || s.destination_type !== 'INSTAGRAM_DIRECT') continue;
    for (const ad of (s.ads && s.ads.data) || []) walk(ad && ad.creative);
  }
  return mergeTexts([], out);
}

// Known texts plus the ones just read, one per normalized text. A text is never
// dropped because the ad changed: older chats opened with it.
function mergeTexts(known, fresh) {
  const seen = new Set();
  return [...(known || []), ...(fresh || [])]
    .map((t) => String(t || '').trim())
    .filter((t) => {
      const n = normalizeText(t);
      if (!isDistinctive(t) || seen.has(n)) return false;
      seen.add(n);
      return true;
    }).slice(-MAX_TEXTS);
}

// The setting: { texts, ads, readAt } where ads are the ones of lib/igAdVideo.js
// and readAt is the last good read from Meta.
function parseTextsSetting(value) {
  try {
    const v = JSON.parse(value);
    return { texts: mergeTexts([], Array.isArray(v.texts) ? v.texts : []), ads: parseAds(v.ads), readAt: v.readAt || null };
  } catch (_) { return { texts: [], ads: [], readAt: null }; }
}

// Did the person open the chat with a button text? `inbound` = the person's
// messages, oldest first. Returns the 1-based position, or 0.
function openedWithButton(inbound, texts) {
  const wanted = new Set((texts || []).filter(isDistinctive).map(normalizeText));
  const first = (inbound || [])[0];
  if (!first || !wanted.size) return 0;
  const t0 = Date.parse(first.dateAdded);
  for (let i = 0; i < Math.min(inbound.length, MAX_POSITION); i++) {
    if (!wanted.has(normalizeText(inbound[i].body))) continue;
    return Date.parse(inbound[i].dateAdded) - t0 <= MAX_MINUTES * 60000 ? i + 1 : 0;
  }
  return 0;
}

function isMarked(contact) {
  return String((contact && contact.source) || '').trim().toLowerCase() === IG_AD_SOURCE.toLowerCase();
}

// The ad read from the chat's video on a marked contact, or null. GHL's own ad,
// when it has one, is the answer and this is not.
function igAdFromVideo(contact) {
  return isMarked(contact) && !firstTouchAd(contact) ? deducedAd(contact) : null;
}

// Marked, and nothing says which ad: the reports' unknown-ad row.
function isUnknownIgAd(contact) {
  return isMarked(contact) && !firstTouchAd(contact) && !deducedAd(contact);
}

// Marked and still saying "not known which": the only value a deduction replaces.
function awaitsAd(contact, fieldId) {
  if (!isUnknownIgAd(contact)) return false;
  const f = (contact.customFields || []).find((x) => x.id === fieldId);
  return Boolean(f && String(f.value || '').trim() === IG_AD_FIELD_VALUE);
}

// Why a contact is not even read, or null when its chat should be checked.
function skipReason(contact) {
  if (!contact) return 'no_contact';
  if (firstTouchAd(contact)) return 'has_ad';
  if (isMarked(contact)) return 'already_marked';
  if (String(contact.source || '').trim()) return 'source_taken';
  if (String((contact.attributionSource && contact.attributionSource.medium) || '').toLowerCase() !== 'instagram') return 'not_instagram';
  return null;
}

// Body of the one contact write. The ad field is added only when it is empty.
function markBody(contact, fieldId) {
  const body = { source: IG_AD_SOURCE };
  if (fieldId && !hasAdField(contact, fieldId)) body.customFields = [{ id: fieldId, field_value: IG_AD_FIELD_VALUE }];
  return body;
}

// ── I/O ─────────────────────────────────────────────────────────────────────

// Every ad set with its ads' creatives, whatever their status, for the button
// texts here and the videos in lib/igAdVideo.js. Throws on a Meta error.
async function fetchAdSets({ meta, adAccountId }) {
  const adSets = [];
  let after = null;
  for (let page = 0; page < 10; page++) {
    const query = { fields: 'destination_type,start_time,ads.limit(100){id,name,created_time,creative{video_id,image_hash,object_story_spec,asset_feed_spec}}', limit: '50' };
    if (after) query.after = after;
    const res = await meta(`/${adAccountId}/adsets`, query);
    adSets.push(...(res.data || []));
    after = res.paging && res.paging.next && res.paging.cursors ? res.paging.cursors.after : null;
    if (!after) break;
  }
  return adSets;
}

// The person's messages, oldest first, over every conversation of the contact.
// `complete` is false when a chat is longer than what was read: the opening is
// then unknown and nothing may be concluded from it.
async function readInbound({ ghl, locationId }, contactId) {
  const found = await ghl('GET', `/conversations/search?locationId=${locationId}&contactId=${contactId}&limit=20`);
  const byId = new Map();
  let complete = true;
  for (const c of found.conversations || []) {
    let cursor = null;
    for (let page = 0; ; page++) {
      if (page === 6) { complete = false; break; }
      const d = await ghl('GET', `/conversations/${c.id}/messages?limit=100${cursor ? `&lastMessageId=${encodeURIComponent(cursor)}` : ''}`);
      const box = d.messages && !Array.isArray(d.messages) ? d.messages : { messages: d.messages || [] };
      for (const m of box.messages || []) byId.set(m.id, m);
      if (!box.nextPage || !box.lastMessageId || box.lastMessageId === cursor) break;
      cursor = box.lastMessageId;
    }
  }
  const inbound = [...byId.values()].filter((m) => m.direction === 'inbound')
    .sort((a, b) => Date.parse(a.dateAdded) - Date.parse(b.dateAdded));
  return { inbound, complete };
}

// Verdict for one contact: 'match' (with the position), or why not. Reads only.
async function recognizeIgAdLead(deps, contact, texts) {
  const skip = skipReason(contact);
  if (skip) return { verdict: skip };
  const { inbound, complete } = await readInbound(deps, contact.id);
  if (!complete) return { verdict: 'chat_too_long' };
  if (!inbound.length) return { verdict: 'no_message' };
  const position = openedWithButton(inbound, texts);
  return position ? { verdict: 'match', position } : { verdict: 'other_opening' };
}

// Which ad a marked contact came from, by the video its chat opens with:
// { verdict: 'named', ad } or why not. Reads only. The button text is checked
// again, so a contact marked any other way is never given an ad.
async function adFromChat(deps, contact, { texts, ads }, fieldId) {
  if (!awaitsAd(contact, fieldId)) return { verdict: 'not_waiting' };
  const { inbound, complete } = await readInbound(deps, contact.id);
  if (!complete) return { verdict: 'chat_too_long' };
  const position = openedWithButton(inbound, texts);
  if (!position) return { verdict: 'other_opening' };
  const t0 = Date.parse(inbound[0].dateAdded);
  const opening = inbound.slice(0, MAX_POSITION).filter((m) => Date.parse(m.dateAdded) - t0 <= MAX_MINUTES * 60000);
  const { ad, verdict } = await deduceAd(deps, opening, ads, Date.parse(inbound[position - 1].dateAdded));
  return ad ? { verdict: 'named', ad } : { verdict };
}

module.exports = {
  IG_AD_SOURCE, IG_AD_FIELD_VALUE, UNKNOWN_AD_KEY, UNKNOWN_AD_NAME, TEXTS_KEY, MAX_POSITION, MAX_MINUTES,
  normalizeText, isDistinctive, buttonTextsFromAdSets, mergeTexts, parseTextsSetting, openedWithButton,
  isMarked, isUnknownIgAd, igAdFromVideo, awaitsAd, skipReason, markBody,
  fetchAdSets, readInbound, recognizeIgAdLead, adFromChat,
};
