'use strict';
// A reply that says Max sent something must come from a tool that sent it.
//
// 2026-12-07 14:27 CR: Ron asked Max in a DM to send Gerald a question word for
// word. Max answered "Enviado a Gerald (U0BAAC0KS82) ahora mismo con el
// mensaje exacto que me pasaste" after one model call and no tool at all
// (agent_activity: inbound, llm_call, outbound reply; no tool_call). Gerald
// got nothing. Pure: index.js runs it on every interactive reply of callClaude.

// Tools whose success means something left Max: a message, an email, an
// invite, a scheduled DM, a draft handed to a person for approval, or a GHL
// write. Any of them in the turn and the claim is not judged here (the
// email proxy has its own "only on the success DM" rule).
const SEND_TOOLS = [
  'send_email', 'create_slack_reminder', 'draft_channel_post', 'draft_outbound_email', 'draft_reply_email',
  'add_calendar_attendees', 'create_calendar_event', 'ghl_run_operation', 'add_prospect_note',
];

// First-person or reply-opening claims that something was sent. Third-person
// counts in reports ("47 mensajes enviados a leads") must not match, so every
// pattern needs Max as the subject or the claim at the start of a line.
const CLAIM_PATTERNS = [
  /(^|\n)\s*(?:[^\w\s]{1,3}\s*)?(?:listo[,.!]?\s*)?(?:ya\s+)?(?:enviad[oa]|mandad[oa])(?:\s+(?:a|al|por|ahora)\b|\s*[.!]?\s*(?:$|\n))/i, // "Enviado a Gerald", "✅ Listo, enviado." (not "Enviado: 5")
  /\b(?:ya\s+)?(?:se\s+)?(?:lo|la|le|les|te)\s+(?:envi[eé]|mand[eé]|escrib[ií]|reenvi[eé])(?![\wáéíóúñ])/i, // \b fails after an accented letter           // "le envié", "se lo mandé", "ya le escribí"
  /\b(?:envi[eé]|mand[eé]|reenvi[eé])\s+(?:el|un|una|la|tu|su|ese|este|esa|esta)\s+(?:mensaje|dm|correo|email|recordatorio|pregunta|nota)\b/i,
  /\b(?:acabo\s+de|ya)\s+(?:enviar|mandar|escribir)(?:le|les)?\b/i,                                      // "acabo de enviarle"
  /\bI(?:'ve|\s+have)?\s+(?:just\s+)?(?:sent|messaged|dm'?e?d|emailed|posted|forwarded|pinged)\b/i,       // "I sent", "I've messaged"
  /(^|\n)\s*(?:[^\w\s]{1,3}\s*)?(?:done[,.!]?\s*)?sent(?:\s+(?:to|it|the|your|him|her|them)\b|\s*[.!]?\s*(?:$|\n))/i, // "Sent to Gerald", "Done, sent." (not "Sent: 26")
];

function sendClaim(text) {
  const t = String(text || '');
  for (const re of CLAIM_PATTERNS) {
    const m = re.exec(t);
    if (m) return m[0].trim();
  }
  return null;
}

const looksSpanish = (t) => /[¿¡ñáéíóú]|\b(que|para|el|la|los|las|con|por|ya|mensaje)\b/i.test(String(t || ''));

// The honest reply that replaces a send claim no tool backs.
function correctionText(text) {
  return looksSpanish(text)
    ? 'Corrijo: no envié nada. En esta respuesta no usé ninguna herramienta de envío, así que el mensaje no salió. Puedo programarlo como mensaje directo en Slack para esa persona con un recordatorio dentro de un minuto, o lo envías tú. ¿Cuál prefieres?'
    : 'Correction: I did not send anything. No sending tool ran in this reply, so the message did not go out. I can schedule it as a Slack DM to that person a minute from now, or you can send it yourself. Which do you prefer?';
}

// { text, blocked, claim }. toolsRun: names of the tools that ran without
// error in this turn.
function guardSendClaim(text, toolsRun = []) {
  const claim = sendClaim(text);
  if (!claim) return { text, blocked: false, claim: null };
  if ((toolsRun || []).some((t) => SEND_TOOLS.includes(t))) return { text, blocked: false, claim };
  return { text: correctionText(text), blocked: true, claim };
}

// One line for Max's system prompt, so the model does not make the claim in
// the first place; the guard is the net.
const HONESTY_RULE = '\n\nSENDING: never write that you sent, posted, forwarded, scheduled or delivered anything (a DM, an email, a message, a reminder) unless a tool in this same reply did it and returned success. To message a teammate, use create_slack_reminder with their user ID and a time one minute from now. If no tool can do what was asked, say so plainly.';

module.exports = { SEND_TOOLS, CLAIM_PATTERNS, sendClaim, correctionText, guardSendClaim, HONESTY_RULE };
