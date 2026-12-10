// Max never ends a person's question in silence. Pure: no network, no Slack.
//
// Found 2026-12-09 in 90 days of agent_activity: five questions from a closer
// ("list my calls one by one") got no reply at all. The tool loop spent its
// rounds guessing column names, hit the cap with a tool still pending, and
// returned no text; the handler retried once, got the same, and returned
// without posting. The question was never saved either, so the person's "??"
// reached Max with no memory of what had been asked and he repeated his
// previous answer.
//
// Two layers:
//   1. At the round cap the loop asks for an answer with the tools switched
//      off (buildWrapUpMessages): what he found, or plainly what he could not
//      get.
//   2. If a reply is still empty after the handler's retry, the handler posts
//      a short fallback (emptyReplyFallback) and saves both turns, so the next
//      message has context.

const WRAP_UP_NUDGE =
  'You have used every lookup step available for this question, so no more tools will run. ' +
  'Answer the person now, in their language, with what you already found. ' +
  'If you could not get what they asked for, say that plainly: what you could not get, and what you did find. ' +
  'Do not say you will keep looking or that you will come back: nothing runs after this reply. ' +
  'Never fill the gap with a guess or a number you did not read.';

// The loop left with the model still asking for a tool: the cap was hit.
function needsWrapUp(response) {
  return Boolean(response && response.stop_reason === 'tool_use');
}

// The message chain for the wrap-up call. `currentMessages` ends with the tool
// results of the last round that ran; the pending tool_use turn is dropped by
// the caller (appending it with no results would be an invalid chain). The
// nudge rides the last user message so roles keep alternating.
function buildWrapUpMessages(currentMessages, nudge = WRAP_UP_NUDGE) {
  const msgs = Array.isArray(currentMessages) ? [...currentMessages] : [];
  const last = msgs[msgs.length - 1];
  if (last && last.role === 'user') {
    const blocks = Array.isArray(last.content) ? last.content : [{ type: 'text', text: String(last.content) }];
    msgs[msgs.length - 1] = { role: 'user', content: [...blocks, { type: 'text', text: nudge }] };
  } else {
    msgs.push({ role: 'user', content: nudge });
  }
  return msgs;
}

const FALLBACK = {
  es: 'No pude terminar esto: me quedé sin respuesta antes de llegar al dato. Pídemelo de nuevo con un poco más de detalle (por ejemplo el mes, el cliente o el nombre exacto), o avísale a Ron si es urgente.',
  en: 'I could not finish this one: I ran out of steps before reaching the answer. Ask me again with a bit more detail (the month, the client or the exact name), and I will take another pass.',
};

// What the person reads when a reply is still empty after the retry.
function emptyReplyFallback(lang) {
  return lang === 'en' ? FALLBACK.en : FALLBACK.es;
}

module.exports = { WRAP_UP_NUDGE, needsWrapUp, buildWrapUpMessages, emptyReplyFallback };
