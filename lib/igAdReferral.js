// Instagram DM ad referral: which Meta ad a person answered when they opened
// a DM with us (Ron, 2026-12-18).
//
// Why: Instagram knows the ad behind a DM (the "Ad response" banner), but GHL
// only kept it on about half of the Instagram DM leads, and Meta has no API
// to read it afterwards. Meta sends it once, on the `messages` webhook of the
// first DM, as `message.referral` ({ ad_id, source: 'ADS', type, ref,
// ads_context_data }). So Max listens too and keeps it.
//
// Max never answers these conversations and never stores the message text:
// only who (the Instagram-scoped user id), which ad and when.
//
// Pure: no HTTP, no database. index.js does the I/O. Tested by
// test/ig-ad-referral.test.js.

'use strict';

const crypto = require('crypto');

const KEY_PREFIX = 'ig-ad:';

// Meta signs the raw body with the app secret: X-Hub-Signature-256: sha256=<hex>.
function validSignature(rawBody, header, appSecret) {
  if (!appSecret || typeof header !== 'string' || !header.startsWith('sha256=')) return false;
  const expected = crypto.createHmac('sha256', appSecret).update(rawBody).digest('hex');
  const given = header.slice('sha256='.length);
  if (given.length !== expected.length) return false;
  try { return crypto.timingSafeEqual(Buffer.from(given, 'hex'), Buffer.from(expected, 'hex')); } catch (_) { return false; }
}

// Webhook verification handshake (GET): the challenge to echo, or null.
function verifyChallenge(query, verifyToken) {
  if (!verifyToken || !query) return null;
  if (query.get('hub.mode') !== 'subscribe') return null;
  if (query.get('hub.verify_token') !== verifyToken) return null;
  return query.get('hub.challenge') || '';
}

// Ad referrals in one webhook payload: [{ igUserId, adId, at, adTitle }].
// Our own outgoing messages (echoes) and messages with no ad are skipped.
function extractAdReferrals(payload) {
  const out = [];
  if (!payload || payload.object !== 'instagram') return out;
  for (const entry of payload.entry || []) {
    for (const ev of entry.messaging || []) {
      const msg = ev && ev.message;
      const ref = (msg && msg.referral) || (ev && ev.referral) || null;
      if (!ref || (msg && msg.is_echo)) continue;
      const adId = String(ref.ad_id || '').trim();
      const igUserId = String((ev.sender && ev.sender.id) || '').trim();
      if (!/^\d+$/.test(adId) || !/^\d+$/.test(igUserId)) continue;
      const ms = Number(ev.timestamp);
      const title = ref.ads_context_data && typeof ref.ads_context_data.ad_title === 'string' ? ref.ads_context_data.ad_title : '';
      out.push({
        igUserId,
        adId,
        at: Number.isFinite(ms) && ms > 0 ? new Date(ms).toISOString() : null,
        adTitle: title.replace(/[|\n\r]/g, ' ').trim().slice(0, 80),
      });
    }
  }
  return out;
}

function knowledgeKey(igUserId) { return `${KEY_PREFIX}${igUserId}`; }

// `<ad id>|<ISO time>|<ad title>`. The first ad a person answered is the one kept.
function knowledgeValue(r, nowIso) { return [r.adId, r.at || nowIso, r.adTitle || ''].join('|'); }

function parseKnowledgeValue(value) {
  const [adId, at, adTitle] = String(value || '').split('|');
  return /^\d+$/.test(adId || '') ? { adId, at: at || null, adTitle: adTitle || null } : null;
}

module.exports = { KEY_PREFIX, validSignature, verifyChallenge, extractAdReferrals, knowledgeKey, knowledgeValue, parseKnowledgeValue };
