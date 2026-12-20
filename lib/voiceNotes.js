'use strict';
// Voice notes a lead sends by WhatsApp or Instagram, read as text (Ron, 2026-12-20).
//
// GoHighLevel gives no transcript: a voice note is a message with an empty body
// and one attachment, .ogg on WhatsApp and .mp4 on Instagram (where a video is
// an .mp4 too, and both are served as video/mp4). index.js downloads the file
// and calls OpenAI Whisper. This file holds everything that needs no network:
// which messages qualify, whether a file is sound or video, whether a
// transcript can be trusted, and how the thread reads afterwards.
//
// Fail closed, always: whatever does not pass stays what it was before, media
// that goes to Sebastián with no draft.

const hotReplies = require('./hotReplies');

const MIN = 60 * 1000, DAY = 24 * 60 * MIN;
const msgTime = hotReplies.msgTime;
const msgBody = (m) => String((m && (m.body || m.message)) || '').trim();

const CONFIG = {
  maxBytes: 10 * 1024 * 1024,        // a 10 min voice note is about 5 MB on Instagram, 1.5 MB on WhatsApp
  maxSeconds: 5 * 60,                // longer than this is a monologue for a person (7 of 109 in the sample ran over 2 min)
  maxWaiting: 4,                     // more voice notes in a row than this stay with Sebastián
  maxContext: 4,                     // older voice notes transcribed when a draft is written
  waitingMaxAgeMs: 14 * DAY,
  contextMaxAgeMs: 30 * DAY,
  maxPerDay: 200,                    // transcriptions per CR day and process: a spend guard, not a target
  pauseAfterAccountErrorMs: 60 * MIN, // a rejected key is not retried on every lead
  downloadTimeoutMs: 30 * 1000,
  transcribeTimeoutMs: 90 * 1000,
  maxChars: 5000,
  // Whisper's own decoding thresholds: below them it calls a segment a failure.
  minLogprob: -1.0,
  maxNoSpeech: 0.6,
  // Whisper names the language in English ('spanish'); the two-letter code is
  // accepted too, so a change of format on their side does not refuse every note.
  languages: ['spanish', 'english', 'es', 'en'],
};

// How a transcribed voice note reads in the thread, the classifier and the card.
const MARK = '[audio transcrito]';

// Extension of the attachment -> the extension the file is sent to Whisper with.
// Whisper takes ogg, mp3, wav, m4a and mp4; .oga and .opus are Ogg files.
const SEND_EXT = { ogg: 'ogg', oga: 'ogg', opus: 'ogg', mp3: 'mp3', wav: 'wav', m4a: 'm4a', mp4: 'mp4' };
// One container for sound and for video: only the file says which it is.
const CONTAINER_EXT = new Set(['mp4', 'm4a']);
// Where GoHighLevel stores what a lead sends. The address comes from the
// message, so the download never follows it anywhere else (and never a redirect).
const HOST_RE = /(^|\.)(usercontent\.site|filesafe\.space|leadconnectorhq\.com|msgsndr\.com)$/i;

const attachmentUrl = (a) => (typeof a === 'string' ? a : String((a && a.url) || ''));

function urlExt(url) {
  try {
    const last = new URL(url).pathname.split('/').pop() || '';
    const dot = last.lastIndexOf('.');
    return dot > 0 ? last.slice(dot + 1).toLowerCase() : '';
  } catch (_) { return ''; }
}

function allowedHost(url) {
  try {
    const u = new URL(url);
    return u.protocol === 'https:' && HOST_RE.test(u.hostname);
  } catch (_) { return false; }
}

// A message that can be a voice note: the lead's, no text, exactly one
// attachment with a sound extension. Returns { id, url, ext, sendExt, at, offHost }
// or null. offHost marks a file stored somewhere we do not download from.
function voiceAttachment(m) {
  if (!m || m.direction !== 'inbound' || m.voiceNote || !m.id) return null;
  const list = Array.isArray(m.attachments) ? m.attachments : [];
  if (list.length !== 1 || msgBody(m)) return null;
  const url = attachmentUrl(list[0]);
  const ext = urlExt(url);
  if (!SEND_EXT[ext]) return null;
  return { id: m.id, url, ext, sendExt: SEND_EXT[ext], at: msgTime(m), offHost: !allowedHost(url) };
}

// Same reading as pipelineGuardian.waitingHasMedia: the lead's messages after
// our last answer that carry an attachment or no text.
const isWaitingMedia = (m, since) => !!m && m.direction === 'inbound' && msgTime(m) > since
  && ((Array.isArray(m.attachments) && m.attachments.length > 0) || !msgBody(m));

// The voice notes to transcribe before the guardian decides. `tail` is the same
// list waitingHasMedia reads (analysis.tail). All or nothing: one image, file or
// empty message in the run, one file on an unknown host, one too old, or more
// than maxWaiting, and the run stays media for Sebastián with nothing spent.
function waitingVoiceNotes(tail, { since = 0, now = Date.now() } = {}) {
  const media = (tail || []).filter((m) => isWaitingMedia(m, since));
  if (!media.length || media.length > CONFIG.maxWaiting) return [];
  const notes = media.map(voiceAttachment);
  if (notes.some((n) => !n || n.offHost || now - n.at > CONFIG.waitingMaxAgeMs)) return [];
  return notes.sort((a, b) => a.at - b.at);
}

// A voice note waits on a host we do not download from: GoHighLevel moved its
// storage. Counted in the run log so the fallback to Sebastián is not silent.
function offHostWaiting(tail, { since = 0 } = {}) {
  return (tail || []).filter((m) => isWaitingMedia(m, since)).map(voiceAttachment).filter((n) => n && n.offHost).length;
}

// Older voice notes of the chat, newest first, for the drafter: Max must not ask
// what the lead already said in an audio (Ron, 2026-11-19).
function contextVoiceNotes(messages, { now = Date.now() } = {}) {
  return (messages || []).map(voiceAttachment)
    .filter((n) => n && !n.offHost && now - n.at <= CONFIG.contextMaxAgeMs)
    .sort((a, b) => b.at - a.at).slice(0, CONFIG.maxContext);
}

// Track kinds of an MP4 file: every 'hdlr' box names one ('soun', 'vide', ...).
function mp4Tracks(buf) {
  const kinds = new Set();
  for (let i = buf.indexOf('hdlr', 0, 'latin1'); i !== -1; i = buf.indexOf('hdlr', i + 4, 'latin1')) {
    if (i + 16 <= buf.length) kinds.add(buf.toString('latin1', i + 12, i + 16));
  }
  return kinds;
}

// 'audio' | 'video' | 'unknown', from the bytes and never from the address or
// the content type (Instagram voice notes arrive as video/mp4). Checked against
// real files on 2026-12-20: Instagram voice notes carry one sound track, videos
// a picture track too. Only 'audio' is transcribed.
function fileKind(buf, ext) {
  if (!Buffer.isBuffer(buf) || buf.length < 16) return 'unknown';
  const head = buf.toString('latin1', 0, 4);
  if (CONTAINER_EXT.has(ext)) {
    if (buf.toString('latin1', 4, 8) !== 'ftyp') return 'unknown';
    const kinds = mp4Tracks(buf);
    if (kinds.has('vide')) return 'video';
    return kinds.has('soun') ? 'audio' : 'unknown';
  }
  if (SEND_EXT[ext] === 'ogg') return head === 'OggS' ? 'audio' : 'unknown';
  if (ext === 'wav') return head === 'RIFF' ? 'audio' : 'unknown';
  if (ext === 'mp3') return head.startsWith('ID3') || (buf[0] === 0xff && (buf[1] & 0xe0) === 0xe0) ? 'audio' : 'unknown';
  return 'unknown';
}

// What Whisper writes when there is nothing to hear: lines it learned from
// subtitle files. A short transcript that is one of these is not the lead.
const HALLUCINATION_RE = /subt[ií]tulos?( realizados| creados| hechos)? por|amara\.org|gracias por ver (el|este) v[ií]deo|suscr[ií]b(ete|anse|ase)|thanks? for watching|subtitles by/i;
const HALLUCINATION_MAX_CHARS = 150;

// Can this transcript stand in for the lead's words? `res` is Whisper's
// verbose_json answer ({ text, language, duration, segments }) or a plain string.
// Returns { ok, reason, text, seconds }. Never throws.
function transcriptVerdict(res) {
  const raw = res && typeof res === 'object' ? res : { text: res };
  const text = String(raw.text || '').replace(/\s+/g, ' ').trim();
  const seconds = Number(raw.duration) > 0 ? Number(raw.duration) : 0;
  const bad = (reason) => ({ ok: false, reason, text: '', seconds });
  if (!text) return bad('no_text');
  if (seconds > CONFIG.maxSeconds) return bad('too_long');
  const language = String(raw.language || '').toLowerCase().trim();
  if (language && !CONFIG.languages.includes(language)) return bad('language');
  if (text.length <= HALLUCINATION_MAX_CHARS && HALLUCINATION_RE.test(text)) return bad('hallucination');
  const segs = (Array.isArray(raw.segments) ? raw.segments : []).filter((s) => s && Number.isFinite(Number(s.avg_logprob)));
  if (segs.length) {
    if (segs.every((s) => Number(s.no_speech_prob) > CONFIG.maxNoSpeech)) return bad('no_speech');
    // Mean confidence weighted by how long each segment runs.
    let weight = 0, sum = 0;
    for (const s of segs) {
      const w = Math.max(Number(s.end) - Number(s.start), 0.1) || 0.1;
      weight += w; sum += w * Number(s.avg_logprob);
    }
    if (sum / weight < CONFIG.minLogprob) return bad('low_confidence');
  }
  return { ok: true, reason: null, text: text.slice(0, CONFIG.maxChars), seconds };
}

// The thread with its voice notes as text. transcripts: Map(message id -> text).
// A transcribed message has a body, no attachment and voiceNote: true, so it is
// no longer media. Never mutates: the thread cache keeps GoHighLevel's messages.
function applyTranscripts(messages, transcripts) {
  if (!transcripts || !transcripts.size) return messages || [];
  return (messages || []).map((m) => {
    const text = m && transcripts.get(m.id);
    return text ? { ...m, body: `${MARK} ${text}`, attachments: [], voiceNote: true } : m;
  });
}

// A typed message is cut at `base` characters in the prompts; a voice note runs
// longer than anything a lead types, so it keeps its whole transcript.
const bodyCap = (m, base) => (m && m.voiceNote ? CONFIG.maxChars + MARK.length + 1 : base);

// The transcript for the card's thread, so Sebastián reads the audio instead of
// playing it. '' when the lead's waiting messages hold no transcribed voice note.
const NOTE_MAX_CHARS = 3800;
function transcriptNote(messages, { since = 0 } = {}) {
  const notes = (messages || []).filter((m) => m && m.voiceNote && m.direction === 'inbound' && msgTime(m) > since)
    .sort((a, b) => msgTime(a) - msgTime(b));
  if (!notes.length) return '';
  const head = `🎙️ ${notes.length > 1 ? `${notes.length} notas de voz transcritas` : 'Nota de voz transcrita'} por Max (puede traer errores de dictado; el audio está en la conversación):`;
  const body = notes.map((m) => `> ${msgBody(m).slice(MARK.length).trim()}`).join('\n');
  const text = `${head}\n${body}`;
  return text.length > NOTE_MAX_CHARS ? `${text.slice(0, NOTE_MAX_CHARS - 1)}…` : text;
}

// OpenAI refused the key or the account (not this file): nothing will transcribe
// until a person fixes it, so the caller pauses and tells Ron once a day.
function isAccountError(err) {
  const status = Number(err && err.status);
  const text = `${(err && err.code) || ''} ${(err && err.message) || ''}`;
  return status === 401 || status === 403 || /incorrect api key|invalid_api_key|insufficient_quota|exceeded your current quota|account_deactivated/i.test(text);
}

// A name for the temp file: the id reduced to letters and digits, the extension
// Whisper expects.
const sendName = (note) => `voz_${String((note && note.id) || '').replace(/[^A-Za-z0-9]/g, '').slice(0, 24) || 'nota'}.${(note && note.sendExt) || 'ogg'}`;

module.exports = {
  CONFIG, MARK, SEND_EXT, HALLUCINATION_RE,
  urlExt, allowedHost, voiceAttachment, waitingVoiceNotes, offHostWaiting, contextVoiceNotes,
  mp4Tracks, fileKind, transcriptVerdict, applyTranscripts, bodyCap, transcriptNote, isAccountError, sendName,
};
