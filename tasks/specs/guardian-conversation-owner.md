# Recipe: Pipeline guardian, conversation owner (pilot: Instagram DM ad leads)

**Owner:** Ron   **Status:** draft (spec and step 0 only, nothing built, nothing switched on)
**Written:** 2026-12-18   **Last verified:** 2026-12-18 (step 0 replay, section 10)
**Decision:** strategy repo `docs/plan-of-record.md`, UPDATE 2026-12-18 "Max carries the whole pre-qualification chat for Instagram DM ad leads, as a pilot; Sebastián moves to triage calls". Builds on the guardian rulings of 2026-10-24, 11-17 and 11-24 and on `tasks/specs/pipeline-guardian-phase-a.md`.
**Watched by:** `guardian_watchdog` (exists), extended with the rows of section 4b. Until those rows exist the recipe may run in `shadow` only.

## 1. Job

Carry the whole pre-qualification chat with a new Instagram DM ad lead (greet, qualify, answer the price and the common questions, get the WhatsApp number) and end it in a booked call or in a phone number Sebastián calls. What Sebastián does by hand between calls today.

Sebastián's seat becomes the calls: the triage of what Max books and the numbers Max hands over.

## 2. Schedule

| Field | Value |
|---|---|
| Scheduler | node-cron (ng-agent), declared in `STATIC_CRON_SCHEDULES`, through the recovery wrapper |
| Expression | `*/5 7-21 * * *` for the owner pass (a lead in a live chat cannot wait 15 minutes); the guardian's own `*/15 8-20` is unchanged for everyone else. Hours are a proposal, [confirm] with Ron: one of Sebastián's model chats reached its booking between 20:00 and 22:00 CR, when the guardian is closed |
| Timezone | America/Costa_Rica |
| Mode | `GUARDIAN_OWNER=off` (default) · `shadow` (what Max would send goes to Ron's DM, nothing to leads, Sebastián works as today) · `live` (Max sends) |
| Segment | `GUARDIAN_OWNER_SEGMENT=ig_dm_ads`: open Appointment Setting cards whose first-touch ad (`lib/firstTouchAd.js`, GHL field "Anuncio de origen") belongs to the campaign "Final Boss Campaign - IG DM", created on or after the go-live date. No backfill of older chats |
| Kill switch | `GUARDIAN_OWNER=off` stops the pilot alone in one deploy; `GUARDIAN_DISABLED=true` stops the whole guardian; the tags `guardian-off` and `personal` stop it for one contact; a person writing in the chat stops it for that chat (step 2) |
| Expiry | none. Retirement is Ron's call, in chat. |

## 3. Skills (steps, in order)

| # | Skill | Implemented at | Reads | Writes |
|---|---|---|---|---|
| 1 | Population: pilot-segment cards with a lead message waiting, or a follow-up due | new `lib/guardianOwner.js` `selectOwned()`; data through the guardian's existing conversation and opportunity reads | GHL conversations, opportunities, contact `attributionSource`, `guardian_conversations` | nothing |
| 2 | Screen: everything `guardianScreen()` drops today, plus **human takeover**: a message sent by a person (not Max AI, not a workflow) after Max's last message pauses Max in that chat for 24 hours | `guardianScreen()` plus new `humanTookOver(messages, maxUserId)` | thread | `guardian_conversations.state = human_took_over` |
| 3 | Read the thread, voice notes included: inbound audio (`.mp4` on Instagram, `.ogg` on WhatsApp, both downloadable from the GHL attachment URL) is transcribed and enters the thread as `[audio transcrito] ...`; cached per message id; a note longer than 10 minutes or a failed transcription goes to Sebastián as today. Images and files still go to Sebastián | new `lib/voiceNotes.js`. Provider [confirm]: in step 0 Whisper ran on the Mac; in production the choice is the OpenAI transcription API (Max's `.env` already names `OPENAI_API_KEY`) or keeping audio with Sebastián | GHL attachments | `agent_knowledge` key `guardian:audio:<messageId>` (the text, 30 days) |
| 4 | Understand and write, one model call (the answer must parse: 2% came back as prose in step 0, so the call restates the format on its one retry): what is already known of the ladder (what they sell, to whom, what they charge, how clients arrive, who decides), fit, whether they want the call, confidence 0 to 100, the step, and the message | `buildOwnerPrompt()` pure, `MODEL_AGENT` with `THINKING_OFF`; prompt as replayed in step 0 (`paso0/scripts/replay.js`, to move into the lib with its tests) | step 3, FAQ, the approved price range | nothing |
| 5 | Decide, in code, over the model's step (table 3.1): the guards a model must not be trusted with | `ownerDecision()` pure | step 4, thread, contact | one `guardian_actions` row, kind `owner` |
| 6 | Check the message: `validateOwnerMessage()` (section 4a), then the existing second read (`guardianReview`). A message that fails twice is not sent: the chat goes to Sebastián with the draft as a suggestion | `validateDraft()` extended; `buildReviewPrompt()` as is | step 4 | `guardian_actions.problems` |
| 7 | Send through GHL on the lead's channel, inside Meta's window, never when ours is the newest message unless a follow-up is due; assign contact and card to "Max AI" | the guardian's send path and `guardian_claim_send` | row, window | `guardian_actions.status = sent`; `guardian_conversations` counters |
| 8 | Exit A, calendar (step 1 of the pilot): after the lead says yes, save the phone and email given in chat on the SAME contact, send the team calendar, and follow up until an appointment exists on the contact: at 2 hours, the next morning, and at 2 days, by WhatsApp when the number is known | `ownerFollowUp()`; `GET /contacts/{id}/appointments` | GHL | follow-up rows; `state = booked` when the appointment appears |
| 9 | Exit A, booking (step 2, after the test in section 6): Max offers two real free times (`pickTwoSlots`), the lead picks, Max creates the appointment on the same contact and confirms in chat | `POST /calendars/events/appointments` | GHL calendar | appointment; `state = booked` |
| 10 | Exit B, phone: Max asks only for the number and says Sebastián will call; the number is saved on the contact; Sebastián gets the handoff card (3.2) | `formatHandoffCard()` | row, ficha | Slack DM; `state = handed_off` |
| 11 | Exit C and D: the short honest close for a lead who does not fit; the guardian's existing stop for unsubscribe, angry, legal, sensitive, client | `decideAction()` stop path as is | - | `guardian-off` tag on a stop |
| 12 | Ficha: the ladder fields Max collected are written as a note on the contact, in the FICHA DE TRIAGE layout (`lib/triageFicha.js` reads it), so the call starts with the blanks already filled | `formatFichaNote()` | step 4 | GHL contact note |
| 13 | Daily lines in the 18:00 digest and one morning DM to Ron in the first live week with every chat Max carried the day before | `formatDigest()` extended | both tables | Slack DM |

### 3.1 Decision table (step 5)

| Situation | Action |
|---|---|
| Stop intent (unsubscribe, angry, legal, sensitive, already a client) | stop, as today. Never a message |
| A person wrote in the chat after Max | nothing for 24 hours; Max resumes only if the lead writes and nobody answers in 1 hour |
| Image or file, or audio that could not be transcribed | card to Sebastián, no message |
| Nothing to answer (thanks, emoji, a business auto-reply, "I will let you know") | wait; at most a one-line close |
| A ladder field is missing and the lead is engaged | ask the next one, one per message. Each ladder question is asked once per conversation; the ladder decides, it is not a form |
| The lead says yes to the call, asks for the calendar, asks to be called or offers a time | straight to exit A or B. No further qualifying question, even with ladder fields missing (step 0: Max kept asking the price after the yes) |
| Price question | the approved range, then the next step |
| Question the FAQ answers | answer in one or two sentences, then the next step |
| Question outside the FAQ | exit B (phone). Never a guess |
| Sells to companies or to professionals with a business, the lead wants to move, confidence 80 or more | exit A: propose the call and ask whether they will book if Max sends the calendar; the link only after the yes. What they charge may still be missing: Sebastián closes it on the call |
| Ladder done and confidence 40 to 79, or the lead asks to talk, or an objection repeats | exit B: ask for the number, Sebastián calls |
| Borderline fit: charges 1,000 to 1,500 dollars, gives a range that reaches 1,500, sells to consumers at a high price (real estate, investors, premium mentoring), or has a small line for companies | exit B, never a no-fit close. Doubt is settled by Sebastián's call, not by closing (step 0: the first pass closed 8 of 26 leads who really booked) |
| Clear and beyond doubt: sells only to consumers under 1,000 dollars per sale with no line for companies, or has no offer and no clients | exit C: honest close, after one question on whether they sell or want to sell to companies (Sebastián's own move in the chats) |
| A call was already proposed, agreed or booked with this lead | exit C is blocked in code: confirm, or exit B |
| Instagram or Messenger lead with no WhatsApp on the contact | the number is asked when Max proposes the call or offers Sebastián's call, never in the first message |
| The model asks for the calendar link before a yes, or names a time not in the free-slot list, or sends a second message in a row | blocked in code; the row is marked and nothing is sent |
| 12 messages from Max with no exit | exit B |

### 3.2 Handoff card (step 10), Slack DM to Sebastián

```
📞 Llamar · <Nombre> · <Instagram|WhatsApp> · confianza <n>
Número: <+506 ...>
Negocio: <...> · Vende a: <...> · Cobra: <...> · Le llegan por: <...> · Decide: <...>
Por qué llamar: <one line>
Lo último que le dije: "<Max's last message>"
✅ ya lo llamé · 🗓️ agendado · ❌ no contesta (Max sigue por chat)
🔗 <GHL contact link>
```

Reminders in the card's thread at 30 and 120 minutes. A card with no reaction after 4 open hours goes to Ron.

## 4. CRITERIA

### 4a. Structural contract (machine-checkable)

Every message Max sends in owner mode MUST pass `validateDraft()` as it is today (Spanish, at most 300 characters on chat, no emoji, no opening ¿ or ¡, at most one exclamation mark, none of the banned words, no template phrases, no placeholder, no link outside the approved set), and in addition:

- A figure of four digits or more appears only inside the approved price line, matched by `/de 3[.,]?000 a 7[.,]?000 d[oó]lares/` (the 1,500 and 1,000 of the honest close are the only other figures allowed). Max never repeats a figure the lead gave and never writes a dollar sign.
- The price line appears only when the lead's waiting messages ask the price (step `precio`).
- The calendar link appears only in step `enviar_calendario`, and that step always carries it.
- No claim of having looked at the lead's profile, page or LinkedIn, or of having opened a link, file or video the lead sent: `/(revis[eé]|vi|estuve viendo) (su|tu) (perfil|p[aá]gina|linkedin|sitio|web)/` and `/(ya )?lo vi\b|lo revis[eé]\b/` must not match. Max says the team reviews it before the call.
- One register per message: no usted form in a tú chat, no tú form in an usted chat, no voseo. Max speaks of himself in the masculine.
- At most one question mark outside the qualification template (the greeting "cómo le va?" does not count).
- No request for a number the contact already has.
- A stop writes nothing.

Every handoff card MUST contain, each non-empty after its label: `📞 Llamar ·`, `Número:`, `Negocio:`, `Por qué llamar:`, `🔗 https://app.gohighlevel.com/`.

Checked by: `lib/guardianOwner.js validateOwnerMessage()` and `validateHandoffCard()`, tested in `test/guardian-owner.test.js`. In step 0 the same checks ran inside `replay.js` (function `check`).

### 4b. Numeric thresholds (machine-checkable), pilot segment, CR time

| Metric | Green | Yellow | Red | Window | Warmup |
|---|---|---|---|---|---|
| Median minutes from the lead's message to Max's reply, inside the pass hours | ≤ 10 | 11 to 20 | above 20 | 1 day | n ≥ 7 chats |
| Chats that reach an exit (A, B, C or stop) within 48 hours of the first message | ≥ 60% | 40 to 59% | below 40% | 7 days | n ≥ 7 |
| Calls booked per 100 pilot leads | ≥ 15 | 11.6 to 14.9 (the baseline of 2026-10-14 is 11.6) | below 11.6 | 30 days | n ≥ 30 leads |
| Booked calls that are held | ≥ 65% | 55 to 64% | below 55% | 30 days | n ≥ 7 calls |
| Handoff cards with Sebastián's reaction within 60 minutes | ≥ 80% | 60 to 79% | below 60% | 7 days | n ≥ 7 |
| Messages blocked by 4a or the second read | ≤ 10% | 11 to 20% | above 20% | 7 days | n ≥ 30 messages |
| Rubric score (4c) | ≥ 80 | 70 to 79 | below 70 | weekly | n ≥ 20 chats |
| Messages sent in `off` or `shadow`, to a lead outside the segment, after a human took over, or with a 4a fault | 0 | n/a | any | always | none |
| Divergence: a pilot chat where the lead has waited over 2 pass hours and there is no sent message, no handoff card and no stop | 0 | 1 | 2 or more | 1 day | none |
| Divergence: an exit A chat with the link sent, no appointment and no follow-up row after 24 hours | 0 | 1 | 2 or more | 1 day | none |

Red posts to #ng-pm-agent with `<@Ron>`; the zero-tolerance row posts at once and sets `GUARDIAN_OWNER` back to `shadow` in memory until the next deploy. Checked by `guardian_watchdog`, hourly.

### 4c. Rubric (LLM-judged, whole conversations)

Every Friday, 20 pilot chats of the week are scored against `tasks/specs/guardian-owner-rubric-v1.json` [to write with the shadow week]: read the lead right (answers the last thing said, never asks what was answered, audio included) 30, qualification (the ladder is complete before the call is proposed) 25, the right exit for the confidence 20, voice 15, brevity 10. Scale yes 1.0 / partial 0.5 / no 0.0, weights sum 100, emits `overall_score` 0 to 100, every judgment quotes the line. Pass: `overall_score ≥ 80`. The score feeds the 4b row.

### 4d. Human gate

- **Going live is Ron's call**, in chat, after the blind read of step 0 and a shadow week. Each later step (direct booking, a second segment) is its own call.
- First live week: Ron gets every chat Max carried the day before, each morning, with the GHL link.
- Exit B always ends in a person: Sebastián's reaction on the card, or Ron after 4 open hours.
- Default when nobody answers a card: **do nothing more to the lead** beyond what Max already told them.
- Never auto, in any mode: a price other than the approved range, a discount, a promise of results, a message to a contact tagged `personal` or `guardian-off`, a message to a client, a message outside Meta's window, a message after a person took the chat, a booking on a calendar Ron has not named, anything to a card in Call Booked or later.

## 5. On failure (fail closed)

- GHL read fails: the pass ends and counts it. 3 in a row: `⚠️ CHECK BROKEN` to #ng-pm-agent with `<@Ron>`.
- Model or parse fails: one retry after 15 seconds. Second failure: the chat goes to Sebastián as a signal card. A lead is never left with no owner.
- Message fails 4a or the second read: one rewrite. Second failure: card to Sebastián with the draft as a suggestion.
- Transcription fails: card to Sebastián, as media does today.
- Send fails: retry once after 30 seconds, then `send_failed`, card to Sebastián.
- Booking by API fails (step 2): Max falls back to the calendar link and says so in the chat.
- Never: send a partial message, send in `shadow`, retry a send that returned 2xx, post to #ng-sales-goats.

## 6. Proof it works

- [x] Step 0 replay on real chats, 2026-12-18 (section 10): 462 lead turns, two passes. Nothing was sent to anyone.
- [ ] Ron's blind read of 20 replies (file on Ron's Mac, not in this repo: it holds real chats).
- [ ] One test booking by API on Ron's own test contact, to see whether it fires the same reminder workflows as a widget booking. It writes to the production calendar, so it waits for Ron's go.
- [ ] `test/guardian-owner.test.js`: every row of 3.1, every rule of 4a going red on a planted fault, human takeover, the two divergence checks.
- [ ] Golden replay test (skips cleanly without an API key), fixtures with made-up names: the repo is public.
- [ ] Shadow week to Ron's DM.
- [ ] The 4b zero-tolerance row made to fail on purpose once, and the switch back to `shadow` fired.

## 7. Verdict line (exact strings, 18:00 digest and watchdog)

✅ ALL GREEN: piloto IG: <n> chats, <n> mensajes de Max, <n> agendados, <n> números para Sebastián, <n> no califican, mediana <m> min
⚠️ ISSUES: <qué falló · qué se corrigió solo · qué necesita a Ron>

## 8. Data

Migration `029_guardian_conversations.sql` (applied with Ron's go, before the merge that uses it): `guardian_conversations(id uuid, contact_id text, conversation_id text unique, opportunity_id text, campaign text, mode text, state text check in (qualifying, proposed, calendar_sent, booked, handoff_sent, handed_off, no_fit, stopped, human_took_over, waiting), ficha jsonb, confidence int, exit text, exit_at timestamptz, next_action_at timestamptz, followups_sent int, max_messages int, handoff_slack_ts text, handoff_acked_at timestamptz, last_lead_message_at timestamptz, last_max_message_at timestamptz, created_at, updated_at)`. RLS on, explicit grants to the service role only (new tables no longer get automatic grants since 2026-10-30). Each message stays a `guardian_actions` row (kind `owner`), so the send claim, the caps and the watchdog work as they do today. The transcript of a voice note is the only lead text stored, in `agent_knowledge`, for 30 days.

## 9. Cost

Measured in step 0 (section 10): 0.0076 dollars per lead turn, one call on `MODEL_AGENT` with the system prompt cached (about 3,800 tokens of rules and FAQ). The second read adds one light call per message. At 200 pilot leads a month and 8 lead turns each that is about 12 dollars a month. Logged as `call_site = guardian_owner_*` so the ICM cost report shows the pilot on its own line.

## 10. Step 0: the replay (2026-12-18)

What ran: Max's production model (`claude-sonnet-4-6`, thinking off) got each real chat up to a lead's last message and wrote his reply as owner of the chat. Nothing was sent to anyone. Every reply went through the checks of 4a. Two passes over the same turns: the first with the rules as first written, the second after reading the first.

**The chats:** 173 chats, 462 lead turns. 104 chats of the 2026-12-16 reply audit (207 turns, nearly all WhatsApp backlog leads, not the pilot segment), 55 Instagram chats of the last 45 days (148 turns, the closest thing to the segment), 12 chats that ended in a call (85 turns), Sebastián's 2 model chats (22 turns). 109 voice notes transcribed with Whisper on Ron's Mac: 97 minutes of audio, median 38 seconds, longest 9.9 minutes, none failed.

**Second pass (the one the spec is written from):**

| Measure | Result |
|---|---|
| Messages written / turns where Max stays silent | 411 / 51 |
| Messages that pass every rule of 4a | 348 of 411 (84.7%); first pass 81.3% |
| Price questions answered with the range | 16 of 16 (first pass 15). The team gave a figure in 2 of the 16 |
| Turns with a voice note that Max answered | 42 of 46 (the other 4: nothing to answer yet) |
| Turns with an image or file | 16; 9 handed to Sebastián with no message, 7 had text Max could answer |
| Turns no person ever answered | 54; Max would have written in 32 (Instagram alone: 29, Max in 21) |
| How long the team took when it answered | median 49 minutes; 137 of 408 over 2 hours; 32 over 24 hours |
| Furthest exit Max reached per chat | calendar 48, phone for Sebastián 14, no-fit close 17, stop 1, still qualifying 93 (audit chats were replayed for 3 turns at most, Instagram for 5) |
| The 26 chats where the lead really booked | Max reached the calendar or the phone exit in 24 (first pass 17) |
| Answers that did not come back in the format | 9 of 462 after one retry, all 9 fixed by a retry that restates the format |

Faults in the 411 messages: over 300 characters 19, an exclamation mark in a message that asks a question 18, asks for a number the contact already has 8, banned word 6, a figure outside the approved range 5, the price with no price question in the waiting messages 4 (2 of them answer a price question the team had left open), range written wrong 2, voseo 2, template phrase 2, two questions 1, link outside the calendar step 1, mixed tú and usted 1. In production each of these is a blocked message: one rewrite, then Sebastián.

**What the first pass got wrong, and the rule that came out of it:**

1. **It closed leads Sebastián books.** 63 no-fit closes, 8 of them on the 26 leads who really booked. On one of Sebastián's two model chats it closed the lead at her third message (packages of 650 to 1,500 dollars) where Sebastián answered "viable" and she booked. Of the 4 such leads that can be traced in GHL, 2 carry the `no-fit` tag after their call, so the strict reading was not simply wrong: it is a choice between booking more and spending calls. Rule (3.1): a borderline lead goes to Sebastián by phone, which is what the triage call is for; a no-fit close only when it is beyond doubt, and never once a call has been discussed. Second pass: 33 no-fit closes, 3 on leads who booked, 6 with a call already discussed (blocked in code in the build).
2. **It kept qualifying after a yes.** On the other model chat the lead said she wanted to know more and Max asked what she charges, where Sebastián sent the calendar. Rule (3.1): a yes ends the qualifying; each ladder question is asked once.
3. **It repeated figures the lead gave, and once said "lo vi" about a link it cannot open.** Rules in 4a.

**What step 0 cannot tell:**

- Each turn is judged against the real history, so Max's own earlier messages are never in the thread. A ladder question the team never asked comes back at every turn (the price, on 8 turns of one model chat). Whether a whole conversation carried by Max holds together can only be seen in shadow.
- The second pass was tuned on the same chats it was re-run on. The changes are general rules, but the gain is not an out-of-sample number.
- The checks are patterns. They do not see a wrong claim or a wrong tone. That is what the rubric of 4c and Ron's blind read are for.
- A booked call is not a good call. Step 0 has no way to know which of the calls Max would have booked would be held or would buy.
- Most Instagram chats in the sample are short (42 of 55 never get past the first questions in the 5 turns replayed), so the pilot segment is the least tested part.

**Tú or usted today (a rough count by pattern):** the team wrote in usted in 57 of the 64 Instagram chats and in 81 of the 109 WhatsApp chats. Both of Sebastián's model chats move to tú once the lead does.

**Booking a time the lead offers:** when a lead offers a time ("lunes a las 5"), Sebastián asks for the email and sends the invitation himself; Max in step 1 can only send the calendar link and ask them to pick the time there. That gap is what build step 4 closes.

**Blind read (pending):** 20 turns where both a real reply and a rule-passing reply from Max exist (4 from the model chats, 4 from chats that ended in a call, 6 Instagram, 6 audit), in random order, names kept, phones, emails and links masked. One file on Ron's Mac, outside git.

**Cost:** 6.85 dollars for the whole of step 0 (two passes of 462 calls plus trials). Second pass: 359,733 input tokens, 2,171,835 read from cache, 118,984 output; 0.0076 dollars per lead turn.

Scripts and data stay in the session scratchpad, not in this repo: they hold real chats.

## 11. Build order (each its own PR, none started)

1. **Price range and voice notes for every guardian reply.** The range in `DEFAULT_FAQ`, `PLAYBOOK_RULES` and the drafter's fixed rules; `validateDraft()` accepts the approved line and nothing else with a figure; `decideAction()` stops escalating a price question when the FAQ covers it; `lib/voiceNotes.js`. Production steps outside the merge, each with Ron's go: the `GUARDIAN_FAQ` variable on Railway and its source `~/NG-content/guardian/faq.md`, and the transcription provider.
2. **Owner mode in shadow:** steps 1 to 6 and 12, the table, to Ron's DM.
3. **Owner mode live for the segment:** steps 7, 8, 10, 11 and 13, the watchdog rows.
4. **Direct booking** (step 9), after the API booking test.

## 12. Open, for Ron

- [confirm] The top of the price range: 7,000 as said in the chat, or 7,500, since Growth Partner Launch is $7,497.
- [confirm] Tú or usted in Instagram DMs. The voice rule says usted; section 10 shows how the team writes today.
- [confirm] Which calendar Max sends and books on: the team calendar (`linkedin-flywheel-appointment`) or the one with Ron.
- [confirm] Pass hours (proposed 07:00 to 22:00 CR).
- [confirm] The transcription provider for production.
- Whether an ad-started Instagram chat carries a 7-day window (one human message was delivered through GHL 32 hours after the lead wrote). Until it is confirmed the limit stays 24 hours.

## 13. Out of scope

Leads outside the pilot segment (they stay on the guardian as it runs today), VSL self-serve cards, Call Booked and later stages, the reel guide flow, any change to Kai in ng-automation, reading the lead's LinkedIn profile (Max asks for the link and saves it for Sebastián; he never says he looked).
