'use strict';
// Monthly client report: one Slack post when a client's 30-day report is ready
// to review. The dash writes the report (its numbers and diagnosis) each
// morning a client's cycle closes and calls POST /webhook/monthly-report-ready
// (src/lib/monthly-report/notify.ts in the dash repo) with the shared
// CLIENT_ATTENTION_FEED_SECRET. Max posts it to #ng-marktech-internal and tags
// the two people who review before anything reaches the client: Gerald and
// Valeria (Ron, 2026-12-08, plan of record UPDATE 2026-12-08). Since
// 2026-12-10 a report with nothing flagged sends itself 24 hours later, so
// the post says when; a flagged report still waits for a person.
//
// Everything here is pure (no Slack, no network) and tested in
// test/monthly-report-notice.test.js.

const STATUSES = new Set(['draft', 'needs_attention']);
const DATE = /^\d{4}-\d{2}-\d{2}$/;
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
// Only links back into the dash admin, so the endpoint cannot be used to post
// arbitrary links into a team channel.
const ADMIN_URL = /^https:\/\/dash\.neurogrowth\.io\/admin[^\s|<>]*$/;
const SLACK_USER = /^U[A-Z0-9]{8,12}$/;
/** Valeria and Gerald, the reviewers. Override with MONTHLY_REPORT_REVIEWERS (comma separated Slack user ids). */
const DEFAULT_REVIEWERS = ['U0BAAC0KS82', 'U09Q3BXJ18B'];

/** Slack mrkdwn treats &, < and > as control characters. */
function escapeSlack(s) {
  return String(s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
}

function oneLine(s) {
  return String(s == null ? '' : s).replace(/\s+/g, ' ').trim();
}

function clip(s, max) {
  return s.length <= max ? s : `${s.slice(0, max - 1).trimEnd()}…`;
}

/** The reviewers to tag: the env list when every id in it is a Slack user id, else the default two. */
function reviewersFrom(raw) {
  const ids = String(raw || '').split(',').map(s => s.trim()).filter(Boolean);
  return ids.length > 0 && ids.every(id => SLACK_USER.test(id)) ? ids : DEFAULT_REVIEWERS;
}

/** Validates the dash payload. Fails closed on anything unexpected. */
function checkNotice(body) {
  if (!body || typeof body !== 'object') return { ok: false, problem: 'body is not an object' };
  const id = oneLine(body.id);
  if (!UUID.test(id)) return { ok: false, problem: 'id is not a report id' };
  const clientName = oneLine(body.clientName);
  if (!clientName) return { ok: false, problem: 'clientName missing' };
  if (!DATE.test(body.periodStart) || !DATE.test(body.periodEnd)) return { ok: false, problem: 'period dates must be YYYY-MM-DD' };
  if (!STATUSES.has(body.status)) return { ok: false, problem: `unknown status ${JSON.stringify(body.status)}` };
  const adminUrl = oneLine(body.adminUrl);
  if (!ADMIN_URL.test(adminUrl)) return { ok: false, problem: 'adminUrl is not a dash admin link' };
  const note = oneLine(body.note);
  // Optional: when a clean report sends itself to the client. Anything that is not a date is treated as absent.
  const sendAt = typeof body.autoSendAt === 'string' && !Number.isNaN(Date.parse(body.autoSendAt)) ? new Date(body.autoSendAt).toISOString() : null;
  return {
    ok: true,
    notice: {
      id,
      clientName: clip(clientName, 120),
      periodStart: body.periodStart,
      periodEnd: body.periodEnd,
      status: body.status,
      note: note ? clip(note, 200) : null,
      adminUrl,
      autoSendAt: body.status === 'draft' ? sendAt : null,
    },
  };
}

/** Why a report needs a look, in the team's words. The dash sends a short code or a sentence. */
function reasonText(note) {
  if (!note) return 'the automatic check flagged it';
  if (note === 'no_activity_in_period') return 'no outreach at all in the period, so there is no diagnosis: check the campaign in Prosp first';
  if (note.startsWith('diagnosis_failed')) return 'the diagnosis could not be written: use Regenerate with a note';
  const findings = note.match(/^validation: (\d+) finding/);
  if (findings) return `the automatic check found ${findings[1]} thing${findings[1] === '1' ? '' : 's'} to read before approving`;
  return escapeSlack(note);
}

/** "Dec 11, 6:23 AM" in Costa Rica, where the team reads it. */
function sendTimeText(iso) {
  return new Date(iso).toLocaleString('en-US', { timeZone: 'America/Costa_Rica', month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit' });
}

/** The Slack text. `mentions` are Slack user ids; empty on a dry run. */
function formatNotice(notice, { mentions = [] } = {}) {
  const tag = mentions.map(id => `<@${id}>`).join(' ');
  const lines = [
    `${tag ? `${tag} ` : ''}📄 Monthly report ready to review: *${escapeSlack(notice.clientName)}*`,
    `Period: ${notice.periodStart} to ${notice.periodEnd}`,
  ];
  if (notice.status === 'needs_attention') lines.push(`⚠️ Needs a look: ${reasonText(notice.note)}.`);
  if (notice.status === 'needs_attention') {
    lines.push(`<${notice.adminUrl}|Open Monthly reports> · This one does not send by itself. Read both PDFs, then approve and send, regenerate with a note, or skip.`);
  } else if (notice.autoSendAt) {
    lines.push(`⏱️ It goes to the client by itself on ${sendTimeText(notice.autoSendAt)} (Costa Rica).`);
    lines.push(`<${notice.adminUrl}|Open Monthly reports> · Until then anyone in fulfillment can send it now, regenerate it with a note, or skip it.`);
  } else {
    lines.push(`<${notice.adminUrl}|Open Monthly reports> · Read both PDFs, then approve and send, regenerate with a note, or skip.`);
  }
  return lines.join('\n');
}

module.exports = { checkNotice, formatNotice, reviewersFrom, reasonText, sendTimeText, DEFAULT_REVIEWERS };
