// Which Instagram ad brought a lead, read from the video in the chat (Ron,
// 2026-12-21).
//
// Why: the button text proves the person came from an Instagram DM ad, but the
// ads share the text (lib/igAdText.js). The chat also opens with the ad's own
// video, GHL keeps that file, and each ad runs a video of a different length:
// 60.5, 66.1 and 107.9 seconds. 134 of the 186 leads marked on 2026-12-20
// carry one.
//
// It is a deduction, not something GHL recorded, so the field value says so and
// the reports count these people apart. When two ads fit, the closest in time to
// the person's reply wins (Ron, 2026-12-21; see `closestAd`), and "not known" is
// only for a chat with no video of an ad. The video alone proves nothing (the
// same videos are published as reels), so callers check the button text first.
//
// Pure helpers at the top; `readAdVideos` and `deduceAd` do the I/O through
// injected clients. Tested by test/ig-ad-video.test.js.

'use strict';

// The chat's file and the length Meta gives differ by 0.12 s at most in the 134
// chats of 2026-12-21. Within this much they are the same length.
const MATCH_SECONDS = 0.5;
const GHL_BASE = 'https://services.leadconnectorhq.com';
const NOTE = 'deducido por el video del chat';

// ── Field value ─────────────────────────────────────────────────────────────

function deducedFieldValue(ad) { return `${ad.name} (${NOTE}, anuncio ${ad.id})`; }

// The deduced ad back from the contact, in the shape of firstTouchAd.
function deducedAd(contact) {
  for (const f of (contact && contact.customFields) || []) {
    const m = String(f.value == null ? '' : f.value).match(new RegExp(`^(.+) \\(${NOTE}, anuncio (\\d+)\\)$`));
    if (m) return { adId: m[2], adName: m[1], campaign: null, adSet: null, deduced: true };
  }
  return null;
}

// ── Ads and their videos ────────────────────────────────────────────────────

// The Instagram DM ads of `ad sets with creatives`: [{ id, name, launched,
// videoIds }]. `launched` is when the ad could first run: the later of its own
// creation and its ad set's start, as an ISO time, or null.
// The video id sits at a path that changes with the ad format, so this walks
// the creative. An ad with no video id is an image ad only when Meta shows its
// image; otherwise videoIds is null: it may have a video we cannot see.
function adsFromAdSets(adSets) {
  const out = [];
  for (const s of adSets || []) {
    if (!s || s.destination_type !== 'INSTAGRAM_DIRECT') continue;
    for (const ad of (s.ads && s.ads.data) || []) {
      const creative = ad.creative || {};
      const ids = new Set();
      const walk = (o) => {
        if (!o || typeof o !== 'object') return;
        for (const [k, v] of Object.entries(o)) {
          if (k === 'video_id' && v) ids.add(String(v)); else walk(v);
        }
      };
      walk(creative);
      const times = [ad.created_time, s.start_time].map((t) => Date.parse(t)).filter(Number.isFinite);
      const launched = times.length ? new Date(Math.max(...times)).toISOString() : null;
      out.push({ id: String(ad.id), name: String(ad.name || '').trim(), launched, videoIds: ids.size || creative.image_hash ? [...ids] : null });
    }
  }
  return out;
}

// Known ads plus the ones just read. An archived ad, or a video an ad no longer
// uses, stays: a chat may still open with it.
// `seconds` maps video id to length, null when Meta did not give one.
function mergeAds(known, fresh, seconds) {
  const byId = new Map((known || []).map((a) => [a.id, a]));
  for (const a of fresh || []) {
    const before = byId.get(a.id) || {};
    const videos = { ...(before.videos || {}) };
    for (const v of a.videoIds || []) videos[v] = seconds[v] || videos[v] || null;
    byId.set(a.id, { id: a.id, name: a.name, launched: a.launched || before.launched || null, videos, unseen: a.videoIds === null });
  }
  return [...byId.values()];
}

// The setting row's list, or [] when it is not there yet.
function parseAds(list) {
  return (Array.isArray(list) ? list : []).filter((a) => a && /^\d+$/.test(a.id) && a.name && a.videos && typeof a.videos === 'object');
}

// Ads whose video cannot be recognized in a chat, because Meta gave no length.
function adsWithoutLength(ads) {
  return (ads || []).filter((a) => a.unseen || Object.values(a.videos).some((s) => !(s > 0)));
}

// Every ad with a video of this length.
function adsByLength(seconds, ads) {
  return (ads || []).filter((a) => Object.values(a.videos).some((s) => s > 0 && Math.abs(s - seconds) <= MATCH_SECONDS));
}

// Ron's rule for a doubt between ads (2026-12-21): "it has to picked the latest,
// meaning the closest in time to the reply". `found` = [{ ad, at }], one per
// video in the chat and ad it fits; `reply` = when the person sent the button
// text. First the video closest to the reply. Two ads with the same video tie
// there: then an ad already running by the reply beats one that was not, and of
// those the one launched closest to it. Ads launched together: the newer id.
function closestAd(found, reply) {
  const rank = ({ ad, at }) => {
    const ran = reply - Date.parse(ad.launched); // NaN when the launch is not known
    return [Math.abs(at - reply), ran >= 0 ? 0 : 1, Number.isFinite(ran) ? Math.abs(ran) : Number.MAX_SAFE_INTEGER];
  };
  const best = [...found].sort((a, b) => {
    const [x, y] = [rank(a), rank(b)];
    return x[0] - y[0] || x[1] - y[1] || x[2] - y[2] || (BigInt(b.ad.id) > BigInt(a.ad.id) ? 1 : -1);
  })[0];
  return best ? best.ad : null;
}

// ── The chat's video ────────────────────────────────────────────────────────

// Files of these messages that GHL stored. A story or reel the person shared
// stays on Instagram's own server (fbsbx.com) and is not the ad's video.
function storedFiles(messages) {
  return (messages || []).flatMap((m) => m.attachments || []).filter((u) => {
    try { const h = new URL(u); return h.protocol === 'https:' && !/(^|\.)fbsbx\.com$/.test(h.hostname); } catch (_) { return false; }
  });
}

// Length of an MP4 from its header, without downloading it: walks the top boxes
// to `moov` and reads `mvhd`. `read(start, length)` returns a Buffer. null when
// it is not an MP4 or has no readable length.
async function mp4Seconds(read) {
  let at = 0;
  for (let i = 0; i < 20; i++) {
    const b = await read(at, 256);
    if (!b || b.length < 16) return null;
    const type = b.toString('latin1', 4, 8);
    if (i === 0 && type !== 'ftyp') return null;
    if (type === 'moov') {
      const h = b.indexOf('mvhd', 8, 'latin1');
      if (h < 0 || b.length < h + 36) return null;
      const long = b[h + 4] === 1;
      const scale = b.readUInt32BE(h + (long ? 24 : 16));
      const units = long ? Number(b.readBigUInt64BE(h + 28)) : b.readUInt32BE(h + 20);
      return scale > 0 && units > 0 ? units / scale : null;
    }
    const size = b.readUInt32BE(0) === 1 ? Number(b.readBigUInt64BE(8)) : b.readUInt32BE(0);
    if (size < 8) return null;
    at += size;
  }
  return null;
}

// ── I/O ─────────────────────────────────────────────────────────────────────

// The ads with their lengths, asking Meta only for lengths not known yet. A
// length Meta does not give is kept as unknown and asked again next time.
async function readAdVideos({ meta }, adSets, known) {
  const fresh = adsFromAdSets(adSets);
  const seconds = {};
  for (const a of known || []) for (const [v, s] of Object.entries(a.videos)) if (s > 0) seconds[v] = s;
  for (const v of new Set(fresh.flatMap((a) => a.videoIds || []))) {
    if (seconds[v]) continue;
    try { seconds[v] = Number((await meta(`/${v}`, { fields: 'length' })).length) || null; }
    catch (e) { seconds[v] = null; console.warn(`ig ad video: length of video ${v} not read: ${e.message}`); }
  }
  return mergeAds(known, fresh, seconds);
}

// Length of one stored file, or null. Some files sit behind a GHL address that
// answers with the real one.
async function fileSeconds({ ghl, fetchFile = fetch }, url) {
  let real = url;
  if (url.startsWith(`${GHL_BASE}/`)) real = (await ghl('GET', url.slice(GHL_BASE.length))).url;
  if (!real) return null;
  return mp4Seconds(async (start, length) => {
    const res = await fetchFile(real, { headers: { Range: `bytes=${start}-${start + length - 1}` }, signal: AbortSignal.timeout(15000) });
    if (res.status === 206) return Buffer.from(await res.arrayBuffer());
    if (res.body && res.body.cancel) await res.body.cancel();
    if (res.status === 416) return null; // past the end of the file
    throw new Error(`file answered ${res.status}`);
  });
}

// The ad the opening messages point to: { ad } or { verdict } with why not.
// `reply` = when the person sent the button text. Reads only.
async function deduceAd(deps, opening, ads, reply) {
  const found = [];
  let verdict = 'no_video';
  for (const m of opening) {
    for (const url of storedFiles([m])) {
      let seconds;
      try { seconds = await fileSeconds(deps, url); }
      catch (e) { verdict = 'video_not_read'; console.warn(`ig ad video: a chat file could not be read: ${e.message}`); continue; }
      if (!seconds) continue; // a photo or a voice note
      const fits = adsByLength(seconds, ads);
      if (!fits.length) verdict = adsWithoutLength(ads).length ? 'ad_length_unknown' : 'other_video';
      for (const ad of fits) found.push({ ad, at: Date.parse(m.dateAdded) });
    }
  }
  const ad = closestAd(found, reply);
  return ad ? { ad } : { verdict };
}

module.exports = {
  MATCH_SECONDS,
  deducedFieldValue, deducedAd, adsFromAdSets, mergeAds, parseAds, adsWithoutLength, adsByLength, closestAd,
  storedFiles, mp4Seconds, readAdVideos, fileSeconds, deduceAd,
};
