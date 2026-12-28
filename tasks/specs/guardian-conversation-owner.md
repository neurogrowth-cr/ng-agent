# Recipe: Pipeline guardian, conversation owner (pilot: Instagram DM ad leads)

**Owner:** Ron   **Status:** dry_run, shadow ON since 2026-12-27 20:31 CR (owner mode in shadow is built since 2026-12-27, #710, build step 2; `GUARDIAN_OWNER=shadow` and `GUARDIAN_OWNER_SINCE=2026-12-28` are set on `ng-pm-MAX` on Ron's go, so conversations new from 2026-12-28 00:00 CR are told to Ron by DM and nothing reaches a lead; migration 029 is applied; section 14 says what was built and where it departs from this spec; live mode is not built. Voice note transcription was built ahead for every guardian conversation on 2026-12-20, #669; since 2026-12-20 20:07 CR Max's `OPENAI_API_KEY` on Railway is a reference to Kai's, and OpenAI accepts it for `whisper-1` (a Slack voice note was transcribed at 20:45 CR); lead voice notes go through the guardian every day since 2026-12-21. The price range by chat was built for every guardian reply on 2026-12-20, #681, and is on in production since 2026-12-23 14:24 CR, when `GUARDIAN_FAQ` on Railway got the range with Ron's go)
**Written:** 2026-12-18   **Last verified:** 2026-12-27 (golden replay of the shadow build on the production model, made-up chats, section 14; the step 0 replay on real chats is of 2026-12-18, section 10)
**Decision:** strategy repo `docs/plan-of-record.md`, UPDATE 2026-12-18 "Max carries the whole pre-qualification chat for Instagram DM ad leads, as a pilot; Sebastián moves to triage calls". Ron's rulings after reading step 0 are UPDATE 2026-12-18 (later) and are written into this spec (section 12 lists them). Builds on the guardian rulings of 2026-10-24, 11-17 and 11-24 and on `tasks/specs/pipeline-guardian-phase-a.md`.
**Watched by:** `guardian_watchdog` (exists), extended with the rows of section 4b. Until those rows exist the recipe may run in `shadow` only.

## 1. Job

Carry the whole pre-qualification chat with a new Instagram DM ad lead, on Instagram and on the sales WhatsApp number (greet, learn what the business is, answer the price and the common questions, get the WhatsApp number) and end it in a booked call or in a phone number Sebastián calls. What Sebastián does by hand between calls today.

Sebastián's seat becomes the calls: the triage of what Max books and the numbers Max hands over.

## 2. Schedule

| Field | Value |
|---|---|
| Scheduler | node-cron (ng-agent), declared in `STATIC_CRON_SCHEDULES`, through the recovery wrapper |
| Expression | `*/5 * * * *` for the owner pass, every hour of every day: a prospect who writes is answered at the hour they write (Ron, 2026-12-18). What Max starts himself (the follow-ups of exit A, any reminder) goes out only between 08:00 and 20:00 CR: Ron accepted 07:00 to 22:00 and said it can be a little shorter, and 08:00 to 20:00 is the guardian's existing window. The guardian's own `*/15 8-20` is unchanged for everyone else |
| Timezone | America/Costa_Rica |
| Mode | `GUARDIAN_OWNER=off` (default) · `shadow` (what Max would send goes to Ron's DM, nothing to leads, Sebastián works as today) · `live` (Max sends) |
| Segment | `GUARDIAN_OWNER_SEGMENT=ig_dm_ads`: open Appointment Setting cards whose first-touch ad (`lib/firstTouchAd.js`, GHL field "Anuncio de origen") belongs to the campaign "Final Boss Campaign - IG DM", created on or after the go-live date. No backfill of older chats. **As built (2026-12-27):** the go-live date is `GUARDIAN_OWNER_SINCE=YYYY-MM-DD` (that Costa Rica day at 00:00; without it nobody is in the pilot), and a lead is in the segment when the ad GHL kept belongs to the campaign, or the "Anuncio de origen" field carries it, or GHL kept no ad and the contact has the Instagram ad mark Max puts when a chat opens with an ad's button text (`lib/igAdText.js`). In the 14 days to 2026-12-27, 24 Instagram leads had an ad in GHL (all of this campaign) and 22 had only the mark, so the ad alone would have left out about half |
| Channels | Instagram and the sales WhatsApp number in GHL. The segment is defined by where the lead came from, not by the channel: the chat usually starts on Instagram and continues on WhatsApp once the lead gives a number. Free text only inside the 24 hours after the prospect's last message, on both. After that Instagram allows nothing; WhatsApp allows only an approved template, sent through a GHL workflow. For a lead who goes quiet that sender already exists: the went-quiet follow-up (#656, `lib/quietFollowUp.js`, four approved templates on day 2, 5 and 10, in shadow since 2026-12-18). The pilot does not build a second one: a pilot lead who goes quiet past the 24 hours falls to it. Reminders of a booked call are not Max's: they go out from the alerts number through dash |
| Fit gate | `GUARDIAN_OWNER_FIT=open` (now: anyone with a business who shows interest goes to the call) · `strict` (the 1,500 dollar floor and companies-only reading of the first passes). Ron's call, 2026-12-18: loose while the calendar has room, tightened by him when it fills. **As built (2026-12-27):** the variable does not exist; the loose gate is the only one in the code, and `strict` is built the day Ron asks for it |
| Kill switch | `GUARDIAN_OWNER=off` stops the pilot alone in one deploy; `GUARDIAN_DISABLED=true` stops the whole guardian; the tags `guardian-off` and `personal` stop it for one contact; a person writing in the chat stops it for that chat (step 2) |
| Expiry | none. Retirement is Ron's call, in chat. |

## 3. Skills (steps, in order)

| # | Skill | Implemented at | Reads | Writes |
|---|---|---|---|---|
| 1 | Population: pilot-segment cards with a lead message waiting, or a follow-up due | new `lib/guardianOwner.js` `selectOwned()`; data through the guardian's existing conversation and opportunity reads | GHL conversations, opportunities, contact `attributionSource`, `guardian_conversations` | nothing |
| 2 | Screen: everything `guardianScreen()` drops today, plus **human takeover**: a message sent by a person (not Max AI, not a workflow) after Max's last message pauses Max in that chat for 24 hours | `guardianScreen()` plus new `humanTookOver(messages, maxUserId)` | thread | `guardian_conversations.state = human_took_over` |
| 3 | Read the **whole** conversation, from its first message, every time (Ron, 2026-12-18): the messages endpoint is paged until it is exhausted and the owner prompt gets all of it. The guardian's `THREAD_MAX_MESSAGES` (80) and the 20-message reader do not apply in owner mode (the longest chat in step 0 had 72 messages). Voice notes included: inbound audio (`.mp4` on Instagram, `.ogg` on WhatsApp, both downloadable from the GHL attachment URL) is transcribed and enters the thread as `[audio transcrito] ...`; cached per message id; a note longer than 5 minutes or a failed transcription goes to Sebastián as today. Images, videos and files still go to Sebastián. **Built for every guardian conversation on 2026-12-20 (#669)** | `lib/voiceNotes.js`. Provider: the OpenAI transcription API (Ron, 2026-12-18; Max's `.env` already names `OPENAI_API_KEY`, but OpenAI rejected the key Max held since at least 2026-11-26; since 2026-12-20 the variable on Railway is a reference to Kai's, see build order 1). GHL gives no transcript: checked 2026-12-18, a voice note comes back with an empty `body`, one attachment and no transcript field on both channels; what the team reads is a feature of the phone apps. In step 0 Whisper ran on the Mac | GHL attachments | In the process only (message id to text). As built, the transcript is not stored: it is the lead's own words. A deploy transcribes the waiting notes once more |
| 4 | Understand and write, one model call (the answer must parse: 2% came back as prose in step 0, so the call restates the format on its one retry): what is already known of the ladder (what they sell, to whom, what they charge, how clients arrive), whether there is a business at all (`tiene_negocio`), whether they want the call, confidence 0 to 100, the step, and the message | `buildOwnerPrompt()` pure, `MODEL_AGENT` with `THINKING_OFF`; prompt as replayed in the third pass of step 0 (`paso0/scripts/replay.js`, to move into the lib with its tests). Its voice section is Kai's: the casual style and the paragraph rule of ng-automation `lib/writing-style.js`, and the craft rules of `lib/reply-playbook.js` | step 3, FAQ, the approved price range | nothing |
| 5 | Decide, in code, over the model's step (table 3.1): the guards a model must not be trusted with | `ownerDecision()` pure | step 4, thread, contact | one `guardian_actions` row, kind `owner` |
| 6 | Finish the message in code, the way Kai does (`finalizeOwnerMessage()`: lowercase opening unless the first word is a name, a capital after every sentence end, a block of 200+ characters split into paragraphs; a port of Kai's `applyWritingStyle` and `formatParagraphs`). Then check it: `validateOwnerMessage()` (section 4a), then the existing second read (`guardianReview`). A message that fails twice is not sent: the chat goes to Sebastián with the draft as a suggestion | `validateDraft()` extended; `buildReviewPrompt()` as is | step 4 | `guardian_actions.problems` |
| 7 | Send through GHL on the lead's channel, inside Meta's window, never when ours is the newest message unless a follow-up is due; assign contact and card to "Max AI" | the guardian's send path and `guardian_claim_send` | row, window | `guardian_actions.status = sent`; `guardian_conversations` counters |
| 8 | Exit A, calendar (step 1 of the pilot), in three moves that never share a message: (a) Max says the next step is a short call and asks whether it is fine to send the calendar link so they book; (b) only after the prospect's yes in the conversation (`calendarGate()`, section 4a), Max saves the phone and email given in chat on the SAME contact and sends the team calendar, `linkedin-flywheel-appointment` (Ron, 2026-12-18); (c) Max follows up until an appointment exists on the contact: at 2 hours and the next morning as free text inside the 24 hours, between 08:00 and 20:00 CR, by WhatsApp when the number is known; past the 24 hours the went-quiet follow-up (#656) takes it with its approved templates | `calendarGate()` pure; `ownerFollowUp()`; `GET /contacts/{id}/appointments` | GHL | follow-up rows; `state = booked` when the appointment appears |
| 9 | Exit A, booking (step 2, after the test in section 6): Max offers two real free times (`pickTwoSlots`), the lead picks, Max creates the appointment on the same contact and confirms in chat | `POST /calendars/events/appointments` | GHL calendar | appointment; `state = booked` |
| 10 | Exit B, phone: Max asks only for the number and says Sebastián will call; the number is saved on the contact; Sebastián gets the handoff card (3.2) | `formatHandoffCard()` | row, ficha | Slack DM; `state = handed_off` |
| 11 | Exit C and D: the short honest close, only for someone with no business at all while the fit gate is `open`; the guardian's existing stop for unsubscribe, angry, legal, sensitive, client | `decideAction()` stop path as is | - | `guardian-off` tag on a stop |
| 12 | Ficha: the ladder fields Max collected are written as a note on the contact, in the FICHA DE TRIAGE layout (`lib/triageFicha.js` reads it), so the call starts with the blanks already filled | `formatFichaNote()` | step 4 | GHL contact note |
| 13 | Daily lines in the 18:00 digest and one morning DM to Ron in the first live week with every chat Max carried the day before | `formatDigest()` extended | both tables | Slack DM |

### 3.1 Decision table (step 5)

| Situation | Action |
|---|---|
| Stop intent (unsubscribe, angry, legal, sensitive, already a client) | stop, as today. Never a message |
| A person wrote in the chat after Max | nothing for 24 hours; Max resumes only if the lead writes and nobody answers in 1 hour |
| Image or file, or audio that could not be transcribed | card to Sebastián, no message |
| Nothing to answer (thanks, emoji, a business auto-reply, "I will let you know") | wait; at most a one-line close |
| A ladder field is missing and the lead is engaged | ask the next one, one per message. Each ladder question is asked once per conversation. The ladder prepares Sebastián's call; it is not a filter and not a form |
| The lead says yes to the call, asks for the calendar, asks to be called or offers a time | straight to exit A or B. No further qualifying question, even with ladder fields missing (step 0: Max kept asking the price after the yes) |
| Price question | the approved range, then the next step |
| Question the FAQ answers | answer in one or two sentences, then the next step |
| Question outside the FAQ | exit B (phone). Never a guess |
| Has a business and shows interest; Max knows what they sell and to whom; confidence 70 or more | exit A, move (a): say the next step is a short call (30 minutes, no cost, on their case) and ask whether it is fine to send the calendar link so they book. No link in this message. What they charge and how clients arrive may still be missing: Sebastián covers it on the call |
| The prospect answers yes to the calendar question, or asks for the link or the calendar himself | exit A, move (b): send the team calendar and ask them to confirm here once booked |
| The prospect says yes to "a call" but nobody has asked the calendar question yet, or the answer is not a clear yes ("let me see", "later") | ask the calendar question; no link (Ron, 2026-12-18: the link never goes out before their yes to booking it) |
| Confidence below 70 with the ladder done, or the lead asks to talk, or an objection repeats, or it is unclear whether there is a business | exit B: ask for the number, Sebastián calls |
| Has a business that looks like a poor fit: sells to consumers, charges little, direct sales, a shop, just starting | exit A, or exit B when Max doubts. Never a close while the fit gate is `open` (Ron, 2026-12-18: "we need volume"; step 0: the first pass closed 8 of the 26 leads who really booked). Max does not decide that LinkedIn will not work for them: Sebastián does, on the call |
| No business at all, beyond doubt: a job seeker, a student, a vendor selling to us, the wrong chat, or says so himself | exit C: the short honest close, door open. Checked in code: the close needs `tiene_negocio = no` |
| A call was already proposed, agreed or booked with this lead | exit C is blocked in code: confirm, or exit B |
| Instagram or Messenger lead with no WhatsApp on the contact | the number is asked when Max proposes the call or offers Sebastián's call, never in the first message |
| The message carries the calendar link and `calendarGate()` finds no yes from the prospect | blocked in code; one rewrite that asks the calendar question instead |
| The model names a time not in the free-slot list, or sends a second message in a row | blocked in code; the row is marked and nothing is sent |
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

Every message Max sends in owner mode MUST pass `validateDraft()` as it is today (Spanish, no emoji, no opening ¿ or ¡, at most one exclamation mark, none of the banned words, no template phrases, no placeholder, no link outside the approved set), with the owner length rule in place of the 300 character cap, and in addition:

- **The yes before the link (Ron, 2026-12-18).** The calendar link appears only when `calendarGate(thread)` is true: (a) our last message before the prospect's waiting messages asks or offers the calendar link (it names the calendar, or a link in a sentence about booking, as a question or as an offer; the word inside a URL does not count), and the waiting messages hold a yes (`sí`, `claro`, `dale`, `de acuerdo`, `perfecto`, `ok`, `por favor`, `adelante`, `me parece`, `está bien` and the like) with no deferral (`todavía no`, `le aviso`, `déjeme`, `lo voy a pensar`, `más tarde`, a leading `no`); or (b) the waiting messages ask for the link or the calendar themselves ("pásame el calendario", "cómo agendamos"): Max sends it at once, with no second question (Ron, 2026-12-18: "Sí, de una vez"); or (c) the link was already sent earlier in this thread. In a chat Max owns from the start, (a) is read from state first: `calendar_asked_at`, set by his own proposal. A yes inside a transcribed voice note counts (Claude's reading). Interest, or a yes to "a call", does not.
- **Length and paragraphs (Kai's rule).** At most 450 characters and 4 paragraphs; no paragraph over 260 characters; a message of 200 characters or more with two or more sentences carries a blank line between paragraphs, with the closing question alone in the last one. One or two short sentences (under 160 characters) stay in one block. No bullet lists, no headings.
- **Casual opening (Kai's rule).** The first word is lowercase unless it is the prospect's name or a proper name; a capital follows every period and question mark.
- **The close needs no business.** Step `cierre_no_califica` is valid only with `tiene_negocio = no`.
- **No conditions put to the prospect.** While the fit gate is `open` the message never says from what amount the system works, that it is only for those who sell to companies, or that their case does not fit. The "Calificación" section of the FAQ ("solo B2B califica", "califica desde 1,500 dólares") is not passed to the owner prompt: in the first run of the third pass it was, and Max repeated the 1,500 floor to prospects.
- **Nothing about our own machinery.** No mention of automatic messages, of a system that writes, or of an error of ours.

- A figure of four digits or more appears only inside the approved price line, matched by `/de 3[.,]?000 a 7[.,]?500 d[oó]lares/` (top of the range 7,500: Ron, 2026-12-18). No other figure of four digits or more is allowed. Max never repeats a figure the lead gave and never writes a dollar sign.
- The price line appears only when the lead's waiting messages ask the price (step `precio`).
- The calendar link appears only in step `enviar_calendario`, and that step always carries it.
- No claim of having looked at the lead's profile, page or LinkedIn, or of having opened a link, file or video the lead sent: `/(revis[eé]|vi|estuve viendo) (su|tu) (perfil|p[aá]gina|linkedin|sitio|web)/` and `/(ya )?lo vi\b|lo revis[eé]\b/` must not match. Max says the team reviews it before the call.
- Register: usted by default; the form the team already used when Max takes over a chat (Ron, 2026-12-18). One register per message: no usted form in a tú chat, no tú form in an usted chat, never voseo (any `-ás`, `-és`, `-ís` present form or `contame`-type imperative). Max speaks of himself in the masculine.
- At most one question mark outside the qualification template (the greeting "cómo le va?" does not count).
- No request for a number the contact already has.
- A stop writes nothing.

Every handoff card MUST contain, each non-empty after its label: `📞 Llamar ·`, `Número:`, `Negocio:`, `Por qué llamar:`, `🔗 https://app.gohighlevel.com/`.

Checked by: `lib/guardianOwner.js validateOwnerMessage()` and `validateHandoffCard()`, tested in `test/guardian-owner.test.js`. In step 0 the same checks ran inside `replay.js` (functions `check`, `calendarGate` and `finalize`).

### 4b. Numeric thresholds (machine-checkable), pilot segment, CR time

| Metric | Green | Yellow | Red | Window | Warmup |
|---|---|---|---|---|---|
| Median minutes from the lead's message to Max's reply, at any hour | ≤ 10 | 11 to 20 | above 20 | 1 day | n ≥ 7 chats |
| Chats that reach an exit (A, B, C or stop) within 48 hours of the first message | ≥ 60% | 40 to 59% | below 40% | 7 days | n ≥ 7 |
| Calls booked per 100 pilot leads | ≥ 15 | 11.6 to 14.9 (the baseline of 2026-10-14 is 11.6) | below 11.6 | 30 days | n ≥ 30 leads |
| Booked calls that are held | ≥ 65% | 55 to 64% | below 55% | 30 days | n ≥ 7 calls |
| Handoff cards with Sebastián's reaction within 60 minutes | ≥ 80% | 60 to 79% | below 60% | 7 days | n ≥ 7 |
| Messages blocked by 4a or the second read | ≤ 10% | 11 to 20% | above 20% | 7 days | n ≥ 30 messages |
| Rubric score (4c) | ≥ 80 | 70 to 79 | below 70 | weekly | n ≥ 20 chats |
| Messages sent in `off` or `shadow`, to a lead outside the segment, after a human took over, with a 4a fault, or carrying the calendar link without the prospect's yes | 0 | n/a | any | always | none |
| Divergence: a pilot chat where the lead has waited over 2 pass hours and there is no sent message, no handoff card and no stop | 0 | 1 | 2 or more | 1 day | none |
| Divergence: an exit A chat with the link sent, no appointment and no follow-up row after 24 hours | 0 | 1 | 2 or more | 1 day | none |

Red posts to #ng-pm-agent with `<@Ron>`; the zero-tolerance row posts at once and sets `GUARDIAN_OWNER` back to `shadow` in memory until the next deploy. Checked by `guardian_watchdog`, hourly.

### 4c. Rubric (LLM-judged, whole conversations)

Every Friday, 20 pilot chats of the week are scored against `tasks/specs/guardian-owner-rubric-v1.json` [to write with the shadow week]: read the lead right (answers the last thing said, never asks what was answered, audio included) 30, the conversation moves (knows what they sell and to whom before the call is proposed, no question asked twice) 25, the right exit and the yes before the link 20, voice 15, brevity 10. Scale yes 1.0 / partial 0.5 / no 0.0, weights sum 100, emits `overall_score` 0 to 100, every judgment quotes the line. Pass: `overall_score ≥ 80`. The score feeds the 4b row.

### 4d. Human gate

- **Going live is Ron's call**, in chat, after the blind read of step 0 and a shadow week. Each later step (direct booking, a second segment) is its own call.
- First live week: Ron gets every chat Max carried the day before, each morning, with the GHL link.
- Exit B always ends in a person: Sebastián's reaction on the card, or Ron after 4 open hours.
- Default when nobody answers a card: **do nothing more to the lead** beyond what Max already told them.
- Never auto, in any mode: the calendar link before the prospect's yes, a price other than the approved range, a discount, a promise of results, a message to a contact tagged `personal` or `guardian-off`, a message to a client, a message outside Meta's window, a message after a person took the chat, a booking on a calendar Ron has not named, anything to a card in Call Booked or later.

## 5. On failure (fail closed)

- GHL read fails: the pass ends and counts it. 3 in a row: `⚠️ CHECK BROKEN` to #ng-pm-agent with `<@Ron>`.
- Model or parse fails: one retry after 15 seconds. Second failure: the chat goes to Sebastián as a signal card. A lead is never left with no owner.
- Message fails 4a or the second read: one rewrite. Second failure: card to Sebastián with the draft as a suggestion.
- Transcription fails: card to Sebastián, as media does today.
- Send fails: retry once after 30 seconds, then `send_failed`, card to Sebastián.
- Booking by API fails (step 2): Max falls back to the calendar link and says so in the chat.
- Never: send a partial message, send in `shadow`, retry a send that returned 2xx, post to #ng-sales-goats.

## 6. Proof it works

- [x] Step 0 replay on real chats, 2026-12-18 (section 10): 462 lead turns, three passes, the third with Ron's rulings of that day. Nothing was sent to anyone.
- [ ] Ron's blind read of 20 replies, rebuilt on the third pass (file on Ron's Mac, not in this repo: it holds real chats).
- [ ] One test booking by API on Ron's own test contact, to see whether it fires the same reminder workflows as a widget booking. It writes to the production calendar, so it waits for Ron's go.
- [x] `test/guardian-owner.test.js` (#710, runs in CI): every row of 3.1, every rule of 4a going red on a planted fault, human takeover, the shadow DM contract, and the wiring of the section in `index.js`.
- [ ] The two divergence checks of 4b in that test: they come with the watchdog rows, in build step 3.
- [x] Golden replay test `test/guardian-owner.golden.js` (#710; run by hand, skips cleanly without an API key), made-up names: the repo is public. Run on 2026-12-27 on the production model: 12 chats and 4 planted reviewer errors, all as expected.
- [ ] Shadow week to Ron's DM.
- [ ] The 4b zero-tolerance row made to fail on purpose once, and the switch back to `shadow` fired.

## 7. Verdict line (exact strings, 18:00 digest and watchdog)

✅ ALL GREEN: piloto IG: <n> chats, <n> mensajes de Max, <n> agendados, <n> números para Sebastián, <n> no califican, mediana <m> min
⚠️ ISSUES: <qué falló · qué se corrigió solo · qué necesita a Ron>

## 8. Data

Migration `029_guardian_conversations.sql` (applied 2026-12-27 19:48 CR with Ron's go, a minute before the merge of #710; as built it has two more columns, `segment_by` and `shadow_slack_ts`, and its grants go to `anon` too, see section 14): `guardian_conversations(id uuid, contact_id text, conversation_id text unique, opportunity_id text, campaign text, mode text, state text check in (qualifying, proposed, calendar_sent, booked, handoff_sent, handed_off, no_fit, stopped, human_took_over, waiting), ficha jsonb, confidence int, exit text, exit_at timestamptz, calendar_asked_at timestamptz, calendar_yes_message_id text (the prospect's message that released the link, kept as the record of the yes), next_action_at timestamptz, followups_sent int, max_messages int, handoff_slack_ts text, handoff_acked_at timestamptz, last_lead_message_at timestamptz, last_max_message_at timestamptz, created_at, updated_at)`. RLS on, explicit grants to the service role only (new tables no longer get automatic grants since 2026-10-30). Each message stays a `guardian_actions` row (kind `owner`), so the send claim, the caps and the watchdog work as they do today. The transcript of a voice note is the only lead text stored, in `agent_knowledge`, for 30 days.

## 9. Cost

Measured in the third pass of step 0 (section 10): 0.0086 dollars per lead turn, one call on `MODEL_AGENT` with the system prompt cached and the whole conversation in the message, plus one rewrite on the 40 of 462 turns that needed it. The second read adds one light call per message. At 200 pilot leads a month and 8 lead turns each that is about 14 dollars a month. Transcription is extra: about 0.006 dollars a minute at OpenAI's list price [confirm at build], and step 0 had 97 minutes of audio in 173 chats. Logged as `call_site = guardian_owner_*` so the ICM cost report shows the pilot on its own line.

## 10. Step 0: the replay (2026-12-18)

What ran: Max's production model (`claude-sonnet-4-6`, thinking off) got each real chat up to a lead's last message and wrote his reply as owner of the chat. Nothing was sent to anyone. Every reply went through the checks of 4a. Three passes over the same turns: the first with the rules as first written, the second after reading the first, the third with Ron's rulings of 2026-12-18 (section 12).

**The chats:** 173 chats, 462 lead turns. 104 chats of the 2026-12-16 reply audit (207 turns, nearly all WhatsApp backlog leads, not the pilot segment), 55 Instagram chats of the last 45 days (148 turns, the closest thing to the segment), 12 chats that ended in a call (85 turns), Sebastián's 2 model chats (22 turns). 109 voice notes transcribed with Whisper on Ron's Mac: 97 minutes of audio, median 38 seconds, longest 9.9 minutes, none failed.

**Third pass (the one the spec is now written from):** Kai's casual voice and paragraphs, the yes before the link, the loose fit gate, the 3,000 to 7,500 range, usted by default, the whole conversation in every call, and one automatic rewrite when a rule of 4a fails, as production would do.

| Measure | Third pass | Second pass |
|---|---|---|
| Messages written / turns where Max stays silent | 421 / 41 | 411 / 51 |
| Messages that can go out (pass every rule of 4a) | 416 of 421 (98.8%): 381 at the first try, 35 after the one rewrite; 5 would go to Sebastián | 348 of 411 (84.7%), no rewrite |
| Price questions answered with the range | 16 of 16 | 16 of 16 |
| Turns with a voice note that Max answered | 43 of 46 | 42 of 46 |
| Turns no person ever answered | 54; Max would have written in 37 | 54; 32 |
| No-fit closes | 1 (an employee, no business of his own) | 33 |
| First drafts that closed someone with a business | 7, all caught by the code check and rewritten | not checked |
| Furthest exit per chat | call proposed 95, phone for Sebastián 10, close 1, still qualifying 67 | 48 / 14 / 17 / 93 |
| Instagram chats of the last 45 days (55) | call proposed 16, phone 4, close 1, still qualifying 34 | - |
| The 26 chats where the lead really booked | calendar or phone exit in 25, none closed | 24, 3 closed |
| Call proposals that carry the calendar question | 158 of 161 | - |
| First drafts that carried the link with no yes in the thread | 6 of 462, all blocked by `calendarGate()` and rewritten as the question | - |
| Links that went out on the real chats | 2, both because the prospect asked for the link himself | - |
| Style | 236 messages in paragraphs; median 154 characters, longest 497 (the one length fault). The code lowered the opening capital in 247 messages and put 83 short messages back in one block: the model does not hold the style alone, the code does | median 145 |
| Answers that did not come back in the format | 0 after one retry (2 retries) | 9 |

Faults left in the 421 messages after the rewrite: a figure outside the approved range 2 (both quote a client result, 71,000 dollars), over 450 characters 1, banned word 1 ("closer", the prospect's own job title), asks for a number although the contact has one 1 (a second person's number).

**The ask, the yes, the link (a test of its own, 48 calls).** The real chats almost never hold our calendar question, so the sequence was tested apart: on 24 real chats where Max had proposed the call, his own question was appended and then one reply from the prospect. With a yes ("sí, claro", "dale", "ok", "sí por favor", "me parece bien", "perfecto, páselo"): Max sent the link in 24 of 24, gate open in 24. With a reply that is not a yes ("ok te aviso", "déjeme revisarlo y le digo", "ahorita no puedo, más tarde le escribo", "cuánto dura la llamada?", "mejor llámeme usted", "lo voy a pensar", "y eso tiene algún costo?", "gracias"): Max sent the link in 0 of 24, gate closed in 24; he waited in 13, answered the prospect's question in 8 (asking the calendar question again in 2), and confirmed Sebastián's call in 3.

**What the third pass got wrong on its first run, and what changed:**

1. **The old floor leaked through the FAQ.** The prompt said price is not a filter, and Max still repeated the 1,500 dollar floor to 5 prospects and told 10 that this is meant for those who sell to companies, because the FAQ's "Calificación" section was still in what he read. That section is no longer passed to the owner prompt, and 4a forbids the sentence. Second run: 0.
2. **The gate was first too strict, then too loose.** Looking for our question by its question mark missed real ones. Accepting any mention of a link matched the word inside a document URL, and 3 links went out on a false yes ("ok te aviso" after a follow-up that shared a document). The gate now needs our last message to ask or offer the calendar link, and a deferral is not a yes. In production the first key is state, not a pattern: `calendar_asked_at` is set by Max's own proposal.
3. **Short messages were split in two.** 124 messages under 160 characters came out as two blocks. One or two short sentences now stay together.
4. **A company name at the start of a message lost its capital** (the lowercase opening is applied in code). The build keeps the capital on a first word that is a name in the thread.

**Second pass:**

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

- The whole conversation up to each turn was in every call (the longest chat has 72 messages). What is never in a real thread is Max's own earlier messages, so he proposes the call again at each turn of the same chat (161 proposals in 95 chats).
- The ask, the yes and the link were tested on appended replies, not on real answers to Max's question. How prospects really answer it is seen in shadow.
- The loose fit gate sends more people to the call (95 chats against 48). Step 0 cannot say how many of those calls would be held or would buy; that is the 30-day read.

- Each turn is judged against the real history, so Max's own earlier messages are never in the thread. A ladder question the team never asked comes back at every turn (the price, on 8 turns of one model chat). Whether a whole conversation carried by Max holds together can only be seen in shadow.
- The second pass was tuned on the same chats it was re-run on. The changes are general rules, but the gain is not an out-of-sample number.
- The checks are patterns. They do not see a wrong claim or a wrong tone. That is what the rubric of 4c and Ron's blind read are for.
- A booked call is not a good call. Step 0 has no way to know which of the calls Max would have booked would be held or would buy.
- Most Instagram chats in the sample are short (42 of 55 never get past the first questions in the 5 turns replayed), so the pilot segment is the least tested part.

**Tú or usted today (a rough count by pattern):** the team wrote in usted in 57 of the 64 Instagram chats and in 81 of the 109 WhatsApp chats. Both of Sebastián's model chats move to tú once the lead does.

**Booking a time the lead offers:** when a lead offers a time ("lunes a las 5"), Sebastián asks for the email and sends the invitation himself; Max in step 1 can only send the calendar link and ask them to pick the time there. That gap is what build step 4 closes.

**Blind read (pending, rebuilt on the third pass):** 20 turns where both a real reply and a rule-passing reply from Max exist (4 from the model chats, 4 from chats that ended in a call, 6 Instagram, 6 audit; 4 call proposals, 4 qualifying questions, 3 price answers among them), Max in column A in exactly half, names kept, phones, emails and links masked. Both replies are shown starting in lowercase and without opening marks, so the casual opening does not give Max away. One file on Ron's Mac, outside git.

**Cost:** 16.57 dollars for the whole of step 0: 6.85 for the first two passes, 9.72 for the third (two full runs of 462 turns at 4.60 and 3.99, the yes test at 0.83, trials and the gate recheck at 0.30). Final run: 407,538 input tokens, 2,589,552 read from cache, 132,730 output; 0.0086 dollars per lead turn with the rewrites.

Scripts and data stay in the session scratchpad, not in this repo: they hold real chats.

## 11. Build order (each its own PR; step 1 is built and on, the price half since 2026-12-23)

1. **Price range (3,000 to 7,500 dollars) and voice notes for every guardian reply.** The range in `DEFAULT_FAQ`, `PLAYBOOK_RULES` and the drafter's fixed rules; `validateDraft()` accepts the approved line and nothing else with a figure; `decideAction()` stops escalating a price question when the FAQ covers it; `lib/voiceNotes.js`. Production steps outside the merge, each with Ron's go: the `GUARDIAN_FAQ` variable on Railway and its source `~/NG-content/guardian/faq.md` (the price line, and its "Calificación" section, which still carries the 1,500 dollar floor). **Voice notes are built (#669, 2026-12-20)**: `lib/voiceNotes.js` picks the voice notes, the guardian downloads each and calls `transcribeAudio()` (OpenAI Whisper, the function behind Slack voice DMs). **They do not transcribe yet.** The line that stood here on 2026-12-19 said transcription needed no new key; that was wrong. The function and `OPENAI_API_KEY` exist, but OpenAI rejects the key: the last Slack voice note (2026-11-26) failed with 401 and the local copy fails on 2026-12-20. Production step outside the merge, done on 2026-12-20 20:07 CR with Ron's go: `OPENAI_API_KEY` on ng-pm-MAX is a Railway reference to Kai's variable, one key for both. OpenAI accepts it for `whisper-1`: a voice note Ron sent Max in Slack was transcribed at 20:45 CR the same day. Still to see: the first lead voice note through the guardian (the download from GHL storage and Whisper's `verbose_json` answer). If OpenAI ever rejects the key, every audio goes to Sebastián as before and Max DMs Ron once a day. **The price range is built (#681, 2026-12-20) and on in production since 2026-12-23.** The switch is the FAQ in force: `priceByChat(faq)` is true when it carries `de 3,000 a 7,500 dólares`. Only then does a price question (the classifier's `price_question`) become a reply instead of a hot signal, do the drafter and the second read get the price rules, and does `validateDraft()` let the approved line through, and only when the lead asked. Any other amount passes only if the FAQ states it, so the old 1,500 dollar floor stops passing once the FAQ drops it. Railway's `GUARDIAN_FAQ` carries the range since 2026-12-23 14:24 CR (Ron's go). The same text changed the "Calificación" section on Ron's word that day: companies or people both qualify, from 1,000 dollars per client. Since 2026-12-24 a lead who charges 600 to 1,000 also goes to the call, and the honest close stays only under 600 (Ron, strategy #276). That close goes out on Max's own after 15 minutes when the second read passes it (Ron, 2026-12-24, strategy #277): since #701 the second read gets the FAQ's "Calificación" section and stops a close with no stated price, over the cut or in another currency; each run logs `closeRules` (#702). The quotes of the old section elsewhere in this spec ("solo B2B califica", "califica desde 1,500 dólares") are from before that change. `lib/igGuideReplies.js` keeps its own older price check.
2. **Owner mode in shadow:** steps 1 to 6 and 12, the table, `calendarGate()` and `finalizeOwnerMessage()` with their tests, to Ron's DM. **Built 2026-12-27 (#710), on in shadow since 2026-12-27 20:31 CR (Ron's go), for conversations new from 2026-12-28.** Section 14 says what it does. The switch is two Railway variables: `GUARDIAN_OWNER=shadow` and `GUARDIAN_OWNER_SINCE`; `GUARDIAN_OWNER=off` stops it.
3. **Owner mode live for the segment:** steps 7, 8, 10, 11 and 13, the watchdog rows.
4. **Direct booking** (step 9), after the API booking test.

## 12. Ron's rulings of 2026-12-18, and what is still open

Ruled by Ron after reading step 0 (plan of record, UPDATE 2026-12-18 later):

1. Top of the price range: 7,500.
2. Usted is the preferred form; Max keeps the form already used when he takes over a chat.
3. The calendar is the team one, `https://api.leadconnectorhq.com/widget/bookings/linkedin-flywheel-appointment`.
4. The prospect's yes comes before the calendar link, always.
5. Loose fit gate while the calendar has room: volume first.
6. The whole conversation is read before every message.
7. Voice: Kai's casual style, long messages in paragraphs.
8. A prospect who writes is answered at any hour; what Max starts stays in a day window.
9. Voice notes: OpenAI, since GHL gives no transcript. Checked again on 2026-12-19 on real WhatsApp and Instagram voice notes, after Ron asked whether "the transcript option" could be used: the message carries an empty body and one audio attachment, and GHL's transcription endpoint is for call recordings only (`CONVERSATIONS_MSG_RECORDING_NOT_FOUND`). The transcript the team sees on a phone is made by the app on that phone and never reaches GHL. Built on 2026-12-20 (#669) for every guardian conversation (Ron: "Sí, constrúyela"); the cap is 5 minutes, not 10 (1 of the 109 step 0 notes runs longer).
10. Channels: Instagram and the sales WhatsApp number.

Still open:

- Claude's reading of ruling 4, not put to Ron as its own question: a yes inside a voice note counts because the transcript is stored. (The other reading is closed: Ron confirmed on 2026-12-18 that a prospect who asks for the link himself gets it at once.)
- Whether the casual voice also applies to the guardian's drafts outside the pilot (the cards Sebastián approves), or only to the chats Max owns. Built for the pilot only until Ron says.
- Whether an ad-started Instagram chat carries a 7-day window (one human message was delivered through GHL 32 hours after the lead wrote). Until it is confirmed the limit stays 24 hours.
- The test booking by API (section 6), with Ron's go.

## 13. Out of scope

Leads outside the pilot segment (they stay on the guardian as it runs today), VSL self-serve cards, Call Booked and later stages, the reel guide flow, any change to Kai in ng-automation, reading the lead's LinkedIn profile (Max asks for the link and saves it for Sebastián; he never says he looked).

## 14. Build step 2 as built (2026-12-27, #710): owner mode in shadow

**What runs when it is on.** `runGuardianOwnerCheck`, every 5 minutes through the recovery wrapper, every hour of every day. It reads the conversations with a message in the last 24 hours that were born on or after `GUARDIAN_OWNER_SINCE`, keeps the ones the guardian's screen keeps (no clients, no `personal`, no `guardian-off`, no card at Call Booked or later) and that are in the segment, reads the whole thread (voice notes as text, like the guardian), and for each lead turn not yet told: writes (`guardian_owner_writer`, `MODEL_AGENT`), finishes and checks the message against 4a, rewrites once when a rule fails, runs the second read (`guardian_owner_reviewer`), decides by the table of 3.1, and tells Ron.

**What Ron sees.** One DM per conversation (name, channel, link to the contact, the last turn), and in its thread one reply per lead turn: what the lead wrote, the step, the message Max would send or why he would stay quiet, stop, or pass it to Sebastián, whether it passed the rules and the second read, and what Max already knows about the business. The first time a conversation reaches exit A or B the thread also gets the ficha as it would be written.

**What it never does in this build.** It sends nothing to a lead, writes nothing on the contact, moves no card and tags nobody: the section has no GHL write. `GUARDIAN_OWNER=live` is read as `shadow` with a warning in the log. Sebastián and the guardian keep working those chats as today.

**Rows.** Each turn is one `guardian_actions` row: kind `owner`, status `skipped`, mode `owner_shadow`, step `owner:<lead message id>`, intent = the step, verdict = write, silent, handoff or stop, `last_error` = `owner:revisado` or `owner:duda: ...`. `guardianStats` leaves kind `owner` out, so the 18:00 digest and the watchdog do not count shadow turns. The run log is `agent_activity` action `guardian_owner_run`, written when a pass read a chat, failed, saw a booking or set a dead conversation aside, and once after each boot. The Clarity Brief skips the shadow posts.

**Where it departs from the sections above, and why.**

1. **Segment** (section 2): by the ad, the ad field or the Instagram ad mark, not by the ad alone. About half of the Instagram ad leads have no ad kept by GHL. A lead with no ad and no mark yet is looked at again for 48 hours (the mark is put by an hourly job) before it is left out.
2. **Grants** (section 8): read, insert and update for `anon`, `authenticated` and `service_role`, with RLS on, like `guardian_actions` (migration 022). The spec said service role only, but `index.js` talks to this project with the anon key, so that would have failed every read and write.
3. **Second read** (step 6): its own prompt, `buildOwnerReviewPrompt`. The guardian's reviewer hard-codes the guardian's flow and the qualifying amounts, which contradict owner mode (loose gate, no amounts to the prospect).
4. **Ficha** (step 12): shown in the DM thread and kept in `guardian_conversations.ficha`, not written on the contact. A ficha on the contact counts for the setter leaderboard, and in shadow nobody held that conversation.
5. **Shadow judges every turn on the real chat.** What Max "would have sent" on an earlier turn is not carried into the next one: the thread Max reads is what Sebastián and the lead really wrote. So the calendar gate reads the real thread, human takeover is not applied (a person answers every one of these chats today), and the message cap counts hypothetical messages only.
6. **`GUARDIAN_OWNER_FIT`** (section 2) is not built: the loose gate is the only one.
7. **Voice note transcripts** (section 8) are not stored in `agent_knowledge`: owner mode uses the guardian's reader as it is since #669, which keeps them in memory. The newest 12 voice notes of a thread are read.
8. **The no-business close** (row 11 of 3.1): "no business" means no business we could bring clients to. A vendor writing to sell us something and someone in the wrong chat get the short honest close, like a job seeker or a student. Found on the golden replay: the model asked a web designer who was pitching us a qualifying question.

**Fail closed.** No client list, no pass. Three failed passes in a row: `⚠️ CHECK BROKEN` to Ron's DM, never a team channel. A turn whose record fails three times is skipped and said so in a DM to Ron. A model call that fails is not a try: the turn waits for the next pass. A conversation deleted or merged in GHL (its messages read answers 400, 404, 410 or 422) is set aside until it gets a new message; two or more refused in a pass with none read is GHL refusing, and the pass fails.

**Caps.** 4 turns a pass, 150 a day. Measured on the golden replay: about 0.01 dollars a lead turn (writer with the system prompt cached, plus the second read), in line with section 9.

**Turning it on** (each a Railway variable on `ng-pm-MAX`, a restart, with Ron's go): `GUARDIAN_OWNER=shadow` and `GUARDIAN_OWNER_SINCE=<day>`. Off again: `GUARDIAN_OWNER=off`.

**Still open before live:** Ron's blind read, the shadow week, the 4b watchdog rows with their two divergence checks, and build steps 3 and 4.
