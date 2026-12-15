'use strict';
// Prospect WhatsApp replies: one Slack post in #ng-sales-goats for each message
// a sales prospect sends to the call-reminders number (+506 7198 8208). The
// dash sends the prospect four reminders per strategy call and answers any
// message automatically with the link to the sales WhatsApp; it then calls
// POST /webhook/prospect-whatsapp-reply (dash src/lib/call-reminders/inbound.ts,
// alertSetter) with the shared CLIENT_ATTENTION_FEED_SECRET so the setter can
// follow up (Ron, 2026-12-14, plan of record UPDATE 2026-12-08 (later),
// decision 8; strategy #213).
//
// Everything here is pure (no Slack, no network) and tested in
// test/prospect-whatsapp-reply.test.js.

const MODES = new Set(['live', 'dry_run']);
const MAX_TEXT = 500;
// The dash sends "wa:<WhatsApp message id>"; the WhatsApp id is letters, digits, = + / . _ -
const ID = /^wa:[A-Za-z0-9=+/._:-]{1,200}$/;
const LAST4 = /^\d{1,4}$/;
// The prospect's full number, E.164 (Ron, 2026-12-14: the setter needs it to write to them).
const PHONE = /^\+\d{8,15}$/;
const GHL_CONTACT = /^[A-Za-z0-9]{10,40}$/;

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

function optional(v) {
  const s = oneLine(v);
  return s ? s : null;
}

/** Validates the dash payload. Fails closed on anything unexpected. */
function checkReply(body) {
  if (!body || typeof body !== 'object') return { ok: false, problem: 'body is not an object' };
  const id = oneLine(body.id);
  if (!ID.test(id)) return { ok: false, problem: 'id is not a WhatsApp message id' };
  const phoneLast4 = oneLine(body.phoneLast4);
  if (!LAST4.test(phoneLast4)) return { ok: false, problem: 'phoneLast4 missing' };
  const phone = optional(body.phone);
  if (phone && !PHONE.test(phone)) return { ok: false, problem: 'phone is not an E.164 number' };
  const text = oneLine(body.text);
  if (!text) return { ok: false, problem: 'text missing' };
  const mode = MODES.has(body.mode) ? body.mode : null;
  if (!mode) return { ok: false, problem: `unknown mode ${JSON.stringify(body.mode)}` };
  const ghlContactId = optional(body.ghlContactId);
  if (ghlContactId && !GHL_CONTACT.test(ghlContactId)) return { ok: false, problem: 'ghlContactId is not a GHL id' };
  return {
    ok: true,
    reply: {
      id,
      mode,
      phoneLast4,
      phone,
      text: clip(text, MAX_TEXT),
      prospectName: optional(body.prospectName) ? clip(optional(body.prospectName), 80) : null,
      callTime: optional(body.callTime) ? clip(optional(body.callTime), 120) : null,
      setterId: optional(body.setterId),
      closerId: optional(body.closerId),
      ghlContactId,
      stopRequested: body.stopRequested === true,
    },
  };
}

/** The setter's Slack id to tag: the setter, else the closer, only on an exact match in the map. */
function mentionFor(reply, slackIdForGhlUser) {
  for (const id of [reply.setterId, reply.closerId]) {
    if (!id) continue;
    const slackId = slackIdForGhlUser(id);
    if (slackId && /^U[A-Z0-9]{8,12}$/.test(slackId)) return slackId;
  }
  return null;
}

/** The Slack post, in Spanish (the sales team's language). */
function formatReply(reply, { locationId, mention } = {}) {
  const who = reply.prospectName ? `*${escapeSlack(reply.prospectName)}*` : 'Un prospecto';
  const lines = [
    `💬 ${who} respondió al WhatsApp de recordatorios (${reply.phone ? `<https://wa.me/${reply.phone.slice(1)}|${reply.phone}>` : `número terminado en ${reply.phoneLast4}`})${mention ? ` <@${mention}>` : ''}`,
  ];
  if (reply.callTime) lines.push(`Llamada: ${escapeSlack(reply.callTime)}`);
  lines.push(`> ${escapeSlack(reply.text)}`);
  if (reply.stopRequested) lines.push('🛑 Pidió no recibir más recordatorios. Ya no le llegan.');
  lines.push('Ya recibió la respuesta automática con el enlace al WhatsApp de ventas. Escríbale desde ahí.');
  if (reply.ghlContactId && locationId) {
    lines.push(`<https://app.gohighlevel.com/v2/location/${locationId}/contacts/detail/${reply.ghlContactId}|Ver contacto en GHL>`);
  }
  return lines.join('\n');
}

module.exports = { checkReply, formatReply, mentionFor, escapeSlack };
