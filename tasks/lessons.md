# Lessons

> **Convention (since 2026-08-12): APPEND new lessons at the BOTTOM of this file
> (newest LAST). Never insert at the top — parallel sessions collide when everyone
> writes to the same first lines.**

## 2026-08-07 — Derived metrics that discard their source date create "data doesn't exist" hallucinations

**Symptom.** Max told Ron the portal "doesn't store" activation call dates. It does — `customer_activities.completed_at` joined to a template title containing 'activation call'. Max's own `get_client_status` reads that exact field, computes `daysSince`, then throws the date away and prints only "Day N since activation call".

**Root causes (all four mattered).**
- Tool outputs surfaced only the derived integer, never the source timestamp — so Max's honest reading of its own output was "no date available".
- `search_portal_schema` matches table/column NAMES only; "activation call" is a row VALUE (template title), so schema search structurally can't find it. An empty schema search proves nothing.
- Zero data dictionary in the system prompt — no table map, joins, or recipes.
- The feedback learning loop injected lessons only into scheduled reports; interactive chats got none, so corrections never stuck.

**Takeaways.**
- When a tool computes a derived value (day count, rate, delta), print the source anchor next to it. Costs nothing, kills a whole class of "not stored" claims.
- Keep a PORTAL DATA MAP in the system prompt with canonical recipes for business concepts that live as row values.
- Never let an agent claim data "doesn't exist" without: data map → schema search → at least one actual SELECT.

## 2026-08-07 — `go_live_at` is a provisioning date, not the launch date

**Symptom.** Planned launch-SLA KPI as "activation call → flywheel_ai_onboarding.go_live_at". SQL spot-check: go_live_at PRECEDES the activation call for all 7 checked clients (it's set when the account is provisioned).

**Real launch signal (verified vs Ron's tracking sheet, matches ±2 days):** latest `customer_activities.completed_at` where template title contains 'campaign qa check' or 'campaign validation'.

**Takeaway.** Column names lie. Before anchoring any KPI on a timestamp column, spot-check its ordering against a known ground truth (here: sheet launch dates). One SELECT caught what two independent plans (dash KPI + Max data map) both got wrong.

## 2026-08-04 — Make blueprint edits via API can brick a live scenario; validate modules first

**Symptom.** After adding an HTTP module to `[PROD] GHL Appt Booked → CAPI + Slack Alert` (5148796) via `scenarios_update`, the scenario failed at *initialization* ("Cannot read properties of undefined (reading 'account')"), ran 0 operations, and Make **auto-deactivated** it — live booking webhooks started queuing.

**Root cause.** The `http:ActionSendData` mapper was missing the mandatory `rejectUnauthorized` field (and module-level `parameters: {handleErrors, useNewZLibDeCompress}`). `scenarios_update` accepts an invalid blueprint without complaint; the failure only surfaces on the next incoming event.

**Fixes/takeaways.**
- ALWAYS run `validate_module_configuration` (org 2866980 / team 432699) on any new/edited module BEFORE `scenarios_update` on a live scenario. It caught the missing field precisely.
- After any `scenarios_update`, check `isinvalid`/`isActive` in the response and call `scenarios_activate` if needed — an init error deactivates the scenario and a later update does NOT reactivate it.
- Webhook payloads queue while a scenario is broken/inactive and replay on activation — nothing is lost, but they replay under whatever blueprint is live at that moment (our queued test replayed under the reverted blueprint and posted a stray booked alert).
- Recovery order that worked: revert to last-known-good blueprint → reactivate → validate the new module offline → reapply → re-test with a synthetic webhook POST and confirm via operations count (filtered module = one fewer op).

## 2026-05-13 — Slack listeners on private channels need `message.groups`, not `message.channels`

**Symptom.** The iClosed "Strategy call booked" relay (a `slack.event('message')` listener watching `#ng-sales-goats`) never fired once since it shipped — zero `iclosed-setter-reveal-*` rows in `agent_knowledge`, no threaded setter reveals, despite many qualifying iClosed posts.

**Misleading signals that wasted time.**
- Max clearly *posts* in `#ng-sales-goats` (lead alerts, reports) → assumed it could also receive messages there. It can't: `chat:write` lets a bot post to channels it isn't subscribed to receive from.
- `reaction_added` events from that channel *were* being delivered → assumed message events would be too. Different event/scope path.
- Slack app config showed `message.channels` subscribed + `channels:history` granted + bot was a channel member (`/invite` said "already in this channel"). All true, all irrelevant.

**Root cause.** `#ng-sales-goats` is a **private** channel. Private-channel messages dispatch under `message.groups` (scope `groups:history`), **not** `message.channels` (scope `channels:history`). The app was only subscribed to `message.channels`, so every message in any private channel was silently never delivered.

**How we proved it.** Added a temp trace logging *every* message event the listener received (channel + channel_type). Railway logs showed 100% `channel_type: "im"`, zero for the private channel — definitively "listener never invoked for that channel" vs. a downstream filter bug.

**Fix.** Add the `message.groups` bot event in Slack app config. If `groups:history` is already an approved scope, no reinstall is needed (Socket Mode re-handshakes).

**Takeaways.**
- When a Slack listener targets a channel, check whether it's public or private and subscribe to the matching event (`message.channels` *and/or* `message.groups`). The public/private distinction is invisible in code.
- "Bot posts there fine" and "bot gets reactions there" are NOT evidence the bot receives messages there.
- To distinguish "listener never fires" from "listener fires but filters drop it," trace *before* the first early-return with the broadest possible scope, then narrow.

## 2026-05-08 — Duplicate "New Lead" Slack posts come from GHL, not our code

**Symptom.** Two `🆕 *New Lead*` posts in `#ng-sales-goats` for what looked like the same person, seconds apart. Reported case: Roberto Javier Gomez Avalos / "Rob" at 09:29 CDMX.

**Investigation.** Queried `lead_posts` (ng-agent Supabase) for any pairs <2 min apart over 30 days; cross-joined with `agent_activity` (neurogrowth-proposals) to read message bodies and correlation IDs.

**Findings.**
- 5 duplicate pairs in ~16 hours (table only has 2 days of history — `lead_posts` was added in commit `960792a`, so older data is absent).
- Every pair follows the same shape:
  - First post: full name + email + `Source: Facebook`, often assigned to a setter.
  - Second post (5–36 s later): nickname or partial name, no email, **`Source: Paid Social`**, often unassigned.
- Each pair has **two distinct correlation IDs**, meaning two separate GHL webhook payloads — not one webhook firing twice in our code.

**Root cause.** GHL has (at least) two workflows that both create a contact + fire the lead webhook off the same Meta Lead Ads event:
1. The clean "Facebook Lead Form" workflow (Source=Facebook, full intake).
2. A "Paid Social" workflow that captures only the phone (Source=Paid Social, nickname-only).

So GHL produces two contact records per real lead, each with its own contact_id, and our webhook handler ([index.js:5743](../index.js:5743)) faithfully posts both because dedup is keyed only on `contact_id`.

**Fix locus.**
- **Primary:** GHL workflow config. Either disable the "Paid Social" duplicate creator or make it update the existing Facebook contact instead of creating a new one. This is where the data corruption actually lives — the second contact is junk and pollutes setter_claims, leaderboards, and any per-contact reporting.
- **Secondary (safety net in our code):** add a dedup pass in `handleGHLWebhook` before posting — look up `lead_posts` rows from the last ~30 min, match on normalized phone (last 10 digits) OR email. If a match exists, skip the Slack post and instead drop a threaded reply on the original ("⚠️ GHL created a second contact <id>"). Catches the case even when the GHL config drifts again.

**Pattern to remember.** When you see two "New Lead" posts close in time and the second one has `Source: Paid Social` (or "Social media") + no email + nickname, it's the FB Lead Form → WhatsApp dup. The first post is the real contact; the second is the auto-spawned WA contact.

**Confirmed root cause (added later).** It's not a GHL workflow misconfig — it's GHL's *native* "auto-create contact when an unknown WhatsApp number messages in" behavior. Funnel sequence:
1. Lead submits FB Lead Form → GHL creates contact A with their typed phone + email + Source=Facebook.
2. Thank-you page has a "Start WhatsApp chat" CTA. Lead clicks → opens WhatsApp on their device → they message us.
3. The phone tied to their WhatsApp account differs from what they typed in the form (one's a landline / typed mobile, the other's their actual WA number). GHL doesn't recognize it, auto-creates contact B with Source=Paid Social, no email, and whatever display name WhatsApp surfaces (often a nickname).
4. Both contacts enroll in "New Lead Intake and Assignment (NON-VSL PIPELINES)" workflow → both fire our `/webhook/ghl` → both post to Slack.

**Only happens on FB Lead Form funnels**, not the VSL self-book funnel (no WA click-to-chat there).

**Fixes shipped on our side:**
1. Migration `008_lead_posts_dedup` — phone_last10 + email_lower columns and indexes.
2. Migration `009_lead_posts_source_name` — source + full_name + name_prefix3 columns and indexes.
3. `handleGHLWebhook` ([index.js:5806](../index.js:5806)) — two-tier dedup. (a) Look back 30 min on normalized phone OR email; (b) If no hit AND incoming has no email AND incoming source is non-FB social, fuzzy-match on `name_prefix3` (first 3 chars of first name) against a Facebook-source post within the last 5 min. On match: skip the top-level Slack post + setter DM, threaded-reply on the original ("⚠️ GHL spawned a second contact"), and still record the dup contact_id → original ts so reverse-mirror claims work.

**Cases the fuzzy match still misses.** When the WA display name has a totally different first name from the form (e.g., form: "Warner Zuñiga", WA: "WZM" — initials only). Those will still produce two top-level Slack posts. Acceptable until the GHL-side fix lands.

**Real fix (GHL side, not yet built).** Pre-fill the WhatsApp click-to-chat URL with `?text=…Ref: {{contact.id}}`, then add a GHL workflow on `Inbound Message` that parses the ID and merges/deletes the auto-created dup. See chat 2026-05-08 for full step-by-step. Until that lands, the safety net carries the load.

---

## 2026-07-22 — Financial signals leaked to a team channel (confidentiality boundary)

**What happened.** An evening scheduled report posted to a team channel included the iClosed $360 payment failure AND the Tech-Stack account balance ($185.97). Source: `registerDynamicCron` injected Ron's unread Gmail (`getRecentEmails()`) into EVERY scheduled report prompt regardless of destination channel — a bank/billing notice in the inbox became team-visible output.

**Rule.** Company financials (bank balances, payment failures, billing status, invoices, card/account info) are **Ron-only** until he says otherwise. Ron's Gmail is a confidential source: it must never feed a prompt whose output posts to a team-visible surface.

**Fix shipped.** (1) Email context only injected when `task.channel === RON_SLACK_ID` (DM). (2) Team-channel report prompts carry an explicit CONFIDENTIALITY rule as defense-in-depth. (3) Nightly learning: new `confidential` extraction category → saved as `visibility='private'` knowledge under Ron's user_id, DM'd to Ron, excluded from the public "What I learned tonight" post (proactive-alerts cron only re-broadcasts `shared` alerts, so private entries can't resurface).

**Pattern to remember.** Whenever wiring a new data source into Max, ask: *who can see the output surface this feeds?* A source's sensitivity must be ≤ the audience of every surface it reaches. Gmail/Calendar/GHL-financials → Ron-only surfaces. Slack channels/portal → team surfaces OK.

## 2026-07-28 — A filter that hides data is invisible; verify allowlists against raw counts, not code review

**Symptom.** The Jul 27 Weekly Closer Leaderboard reported Ron at "$0 closed, 0 sold" for a week in which he had closed a $3,500 deal that was correctly logged in `revops_sales_outcomes` the same day.

**Root cause — three independent allowlists, each silently dropping rows at a different layer.**
1. `SALES_FLYWHEEL_SLUGS` (ng-agent) omitted Ron's personal iClosed event slug → `getNonFlywheelCallIds()` classified his calls as partner-consulting and excluded them from every sales report. Also hid a $3,895 win from June.
2. dash's GHL sales-calendar allowlist omitted the "Intro" calendar → those bookings never reached `revops_appointments`.
3. The GHL workflow trigger itself filtered to one calendar → GHL never *sent* the webhook at all.

**Why it stayed hidden for weeks.** Every one of these fails *closed and silently*. An excluded call looks exactly like a call that never happened — there is no error, no log line, no gap in a sequence. Reports rendered confidently with missing rows.

**How we proved each one.** Never by reading the code — always by counting raw rows:
- Ran the leaderboard's exact query against Supabase and diffed the result against the Slack post.
- Counted webhook deliveries by calendar id: **0 for Intro vs 19 for the main calendar** — that single count proved the gap was upstream in GHL, not in dash, and saved fixing the wrong layer.
- Cross-checked "pending" calls against Fathom recordings: 12 of 14 had recordings, proving `pending` meant "outcome not logged", not "call didn't happen".

**Takeaways.**
- **An allowlist is a silent data filter. Any time one exists, get a raw count of what it excludes** — `count(*) where <excluded>` — and confirm every exclusion is intentional by name. Don't trust that the list looks reasonable.
- **When data is missing across a multi-hop pipeline, count at each hop before editing any hop.** The delivery-count check located the true failure point in one query; without it, the dash fix alone would have shipped and changed nothing.
- **Distinguish "no signal" from "negative signal" in every metric.** `pending` (no outcome row) is not `no_show`. Anything derived from a missing row needs an independent source of truth — Fathom recordings are the reliable one for "did this call happen".
- GHL specifics worth remembering: its "In calendar" trigger filter is **single-select** — cover N calendars with N duplicate trigger cards (they OR together into the same action). Its public API is **list-only for workflows** (`GET /workflows/{id}` → 404), and the builder SPA won't render in an automated browser tab, so every workflow edit is manual UI work.
- Vercel blocks deploys whose GitHub commit author has no linked Vercel account, even when that person's *email* is already on the team — it matches on GitHub login. Fix once via Account → Authentication → Login Connections rather than redeploying by hand each time.

## 2026-08-06 — Verify a data recovery by entity identity, never by row count or timing

**Symptom.** Two GHL "Workflow Error Detected" emails. Root cause turned out to be malformed
`customData` keys in two GHL workflows: `Outcome: Follow-up` shipped a literal TAB in the key
(`"\tng_event"`), and `Neurogrowth Dashboard Webhook` collapsed its whole mapping to one key
literally named `undefined`. Both made dash normalize the payload to `unknown` → skipped, while
still returning **200**, so nothing ever alarmed.

**The near-miss.** After the fix, `revops_sales_outcomes` showed 10 fresh `follow_up` rows in a
6-minute burst. Row count roughly matched the 14 lost deliveries, and the timing looked exactly
like a replay. I reported it as "recovered". Cross-checking `contact_id` showed only **1** of the
14 lost contacts overlapped — 9 of the 10 were new people whose outcomes had simply flowed in
correctly post-fix. The backlog of 13 was still missing.

**Takeaways.**
- **A recovery is proven by matching entity IDs, not by counting rows or noticing a plausible
  burst.** "N rows appeared and N were lost" is a coincidence until the identifiers line up.
  The query that settles it is a set difference on the entity key, not a `count(*)`.
- **A fix working for new traffic says nothing about the backlog.** Separate the two claims
  explicitly: "new events flow correctly" and "old events were recovered" need separate proof.
- **200 OK is not success.** Dash returned 200 on every malformed delivery and recorded
  `status='skipped'` in the row. Any ingestion path with a skip/quarantine state needs a
  standing count of skipped-by-reason; otherwise a broken producer is indistinguishable from
  a quiet one. This is the same silent-failure shape as the 2026-07-28 allowlist lesson.
- **Store the raw payload.** `ghl_webhook_deliveries.payload` is the only reason root-causing
  was possible at all, and the only reason replay is still on the table — the follow-up outcome
  existed nowhere else (the admin backfill route pulls appointments/opportunities from the GHL
  API by date and cannot reconstruct it).
- **Check the malformed key at the byte level.** `\tng_event` renders identically to `ng_event`
  in most UIs. Compare `jsonb_object_keys` output, not the rendered label.

## 2026-08-06 — Make blueprints are a shared checkout: fetch-modify-write races clobber parallel edits silently

**Symptom.** The Closer/Setter relabel + setter line pushed to Make scenario 5148796 at 20:01 UTC
was gone by the next booking alert (22:59 UTC): the message still said `Host:` with no setter.
Execution history showed a second `modify` event at 20:11 UTC — a parallel session (working on
CAPI match quality) had fetched the blueprint BEFORE 20:01, made its own edits (`country` field,
`action_source: system_generated`), and pushed the whole thing back, silently reverting the Slack
text. The exact same race ate the 2026-08-05 "Assigned to" edit (project-state recorded it shipped;
the 09:05 UTC blueprint edit that day wiped it).

**Why it happens.** `scenarios_update` wholesale-REPLACES the blueprint — there is no merge, no
version check, no conflict error. Two sessions doing fetch→edit→push always end with last-writer-wins,
and the loser gets zero signal. This is the Make equivalent of the shared-git-checkout rule in
global CLAUDE.md; the remote state can change between your fetch and your push.

**Takeaways.**
- **Fetch immediately before update, never edit a blueprint fetched minutes earlier.** Minimize
  the fetch→push window.
- **After pushing, re-fetch and diff the field you changed** — the update response echoing success
  only proves YOUR write landed, not that it survived. Also scan `executions_list` for `modify`
  events after your own; any later `modify` you didn't make means your edit may be gone.
- **When re-applying over a clobber, merge — don't counter-clobber.** The 20:11 edit contained real
  CAPI improvements; the re-push had to keep them (edit the CURRENT blueprint, not your old copy).
- **When Ron reports "the fix didn't take", check `lastEdit`/modify history FIRST** before assuming
  the original edit was wrong — on this team, concurrent-session clobber is the leading cause.

## 2026-08-04 — An outcome attached to a call that hasn't happened yet is always stale

**Symptom.** Daily Call Roster printed `outcome: no-show` on Daniela Bruno's fresh 2 PM call (and José Manuel's Aug 5 call).

**Root cause chain.** GHL reschedules reuse the appointment (same appointmentId) and keep `appointmentStatus=noshow`; the Outcome workflow re-fires on the update carrying the NEW startTime + the STALE status; dash upserts in place and `revops_sales_outcomes` is unique per appointment — so the old booking's no-show becomes "the outcome" of the upcoming call.

**Rule.** Any report joining `revops_appointments` × `revops_sales_outcomes` must gate on `scheduled_start <= now()` before treating an outcome (or the `attended` boolean) as describing that call. Fixed in `getSalesIntelligence` today-branch + both weekly-stats fns; upstream guard in dash PR #22 (`clearStaleNoShowState`). Also: `reschedule_count` is 0 on rows that demonstrably rescheduled 2-3×  — never use it as a signal.

## 2026-08-04 — Date math on the server clock is wrong after 6 PM CR; label calendar blocks with resolved dates

**Symptom.** On Fridays Max said "tomorrow is the Win Da Week meeting" (it's Mondays).

**Root cause.** `getCalendarEvents` built day windows with `new Date()`+`setDate`/`setHours` — server-local (Railway = UTC), so after 6 PM CR "today" was already tomorrow — and `setHours(29,…)` on the end bound made every window 48h wide. The block was injected as `TOMORROW'S CALENDAR:` with raw ISO event lines (no weekday, organizer's -05:00 offset), so the model had nothing to cross-check the label against and trusted it.

**Rules.** (1) Never compute a "day" from the process clock — derive the CR date string first (`toLocaleDateString('en-CA', { timeZone: 'America/Costa_Rica' })`), then build UTC instants (pattern: `_crMidnightUtc` / `_crDayBoundsUtc`). (2) Any context block making a temporal claim ("today", "tomorrow") must carry the resolved date + weekday in the label AND in each line, so the LLM can catch a mislabel instead of amplifying it. (3) `setHours(29,…)` rolls the date forward a day — it's a window-width bug wearing a convenience-trick costume.

## 2026-08-12 — Parallel sessions clobber each other via stale checkouts and top-of-file docs

**Symptom.** Three confirmed incidents: (1) 2026-05-26 — a docs-only session committed a stale copy of `index.js` (stale stash pop), reverting a just-merged PR's +88 lines; hand-repaired 2 min later (`ad44677`). (2) 2026-08-11 — `f8931ac` (direct push to main, no PR) hand-copied the Make-watchdog code from unmerged branch `make-scenario-watchdog` but rewrote its `project-state.md` entry from stale knowledge — main's docs said hourly polling while the shipped code ran `*/10`, and `dlqCount` + `checkBookingAlertDivergence` went undocumented until 2026-08-12. (3) Same class outside git: Make blueprint fetch-modify-write races (see the 2026-08-06 lesson above).

**Root causes.**
- Sessions editing the shared checkout, where another session's `stash`/`checkout` changes files under them.
- Both `project-state.md` and `lessons.md` prepended new entries at the top — every concurrent session wrote to the same first lines, guaranteeing conflicts or silent overwrites.
- 28 of the 40 commits before this fix went straight to main with no PR, so half the work never got a merge base; hand-copying a branch's code instead of merging it orphans the branch AND forks the docs.

**Fixes shipped 2026-08-12.**
- Docs are now append-at-bottom (newest LAST) with `merge=union` in `.gitattributes`; old entries archived to `tasks/archive/`.
- Repo `CLAUDE.md` + CI + permission deny on `git push origin main`: all changes via PR from an isolated worktree off fresh `origin/main`.

**Takeaways.**
- Never hand-copy code from another session's branch — merge or cherry-pick the actual commit, or the docs and git history fork.
- A "docs-only" commit that touches `index.js` is always a bug; CI now rejects it.
- When two writers share one mutable surface (checkout, Make blueprint, prepend-at-top file), the fix is always the same: isolate copies (worktrees), make writes commutative (append + union), or serialize through a queue (PRs).

## 2026-08-13 — In-memory approval state is unusable for anything a cron triggers

**Symptom.** Designing an "alert fires → Max proposes a fix → human approves → execute" flow, the obvious move was to reuse the existing `APPROVAL_NEEDED` sentinel + "reply yes" machinery. It would have silently failed in production most of the time.

**Why it doesn't work for alerts.** `pendingApprovals` is a plain module-level object: 30-minute TTL, wiped by every Railway deploy, keyed by approver ID only (a second draft silently overwrites the first), no thread awareness, and its stage-2 phrase list is an exact-match English array — "sí", "dale", or even "yes do it" match nothing. That's all fine for its actual use case (a human asks for a draft and approves it seconds later in the same DM). It is completely wrong when the two events are separated by hours and a redeploy, which is exactly the shape of every cron-fired alert.

**The pattern that does work, already in the codebase.** The campaign-draft approval stores the entire payload in the Slack message's own `metadata.event_payload` and rehydrates it via `conversations.history` when someone reacts. No TTL, no server state, survives restarts, works days later. Idempotency comes from whether the bot already reacted to that message.

**Takeaways.**
- **Match approval-state durability to the gap between propose and approve.** Seconds → memory is fine. Hours, or anything a cron starts → the state must live somewhere that survives a deploy. The message itself is the cheapest such place and needs no migration.
- When two approval patterns already exist in a codebase, the newer/more-used one isn't automatically the right one — check what each assumes about elapsed time.
- Post-hoc "has the bot already reacted?" idempotency leaves a real double-execute window when two people react at once. An atomic claim (win `reactions.add` or bail on `already_reacted`) closes it.

## 2026-08-13 — Fire-and-forget code makes negative assertions pass vacuously

**Symptom.** A new test asserted "a `no_action` triage verdict posts no proposal" and "a failed triage doesn't post" — both passed on the first run. They were meaningless: the triage call is deliberately fire-and-forget (`fn(...).catch(...)`, not awaited, so it can never block or break the alert loop it rides on), so the assertions ran before the promise chain had done anything at all. The one test that caught it was the *positive* case — "a proposal IS posted" — which failed with 0.

**Takeaway.** Any test asserting that something did NOT happen, against code that starts unawaited async work, must drain the microtask queue first (`await new Promise(r => setImmediate(r))`). Otherwise every negative assertion in that file is green for the wrong reason. Write at least one positive assertion in the same block — it's the only thing that reveals the problem.

## A scraper that returns 0 on error is indistinguishable from a real zero (2026-08-14)

**Symptom.** The weekly recap reported "New contacts this week: 0" for months while GHL was delivering ~100 leads/week. `_scrapeGhlNewContactsToday` had no `res.ok` check: any non-200 body has no `meta.total` and no `contacts`, so the function fell through to `(data.contacts || []).length` → `0`, and `recordObservation` persisted it because `Number(0)` is finite. A dead credential and a genuine zero-lead day produced byte-identical rows. The fake zeros also poisoned the 28-day anomaly baseline, so nothing ever fired to flag it. Compounding it, the call passed GHL **v1** `startDate`/`endDate` params to the **v2** `/contacts/` endpoint, which does not accept them.

**Takeaway.** A metric scraper must **throw** on failure, never return a plausible value. `null`/throw gets recorded as a skip or error; `0` gets recorded as data and silently becomes the baseline. When a metric reads flat-zero for more than a few days, verify it against a raw count from the source before believing it — this is the same failure shape as the `iclosed_calls_held_yest` zombie (audit INS-09), which summed 0 while 31 real appointments existed. Prefer an internal deduped table (`lead_posts`) over a raw third-party count when one exists: it is already error-checked, already deduped, and cannot drift from the rest of the reporting.

## `merge=union` does not apply on GitHub — only to local merges (2026-08-15)

**Symptom.** Two docs PRs that each only *appended* to the bottom of `tasks/project-state.md` still collided: PR #52 flipped to `mergeStateStatus: DIRTY / mergeable: CONFLICTING` the moment PR #53 merged, despite `.gitattributes` declaring `tasks/project-state.md merge=union`.

**Takeaway.** Custom merge drivers live in the local git config and run on the machine doing the merge. GitHub's server-side merge ignores them, so the union guardrail protects `git pull`/`git rebase` on a workstation but does **not** stop a PR from conflicting. When a docs PR goes CONFLICTING: rebase it locally (where union resolves cleanly), verify no entry got duplicated — union keeps *both* sides, so a restructured file can silently gain a second copy of an entry — then force-push. Also merge docs PRs promptly; in this repo `main` moved four times during one PR's life and dirtied it twice.

## 2026-08-15 — The unused-underscore convention can silently kill a whole report

**Symptom.** The Monday delivery gap report had never posted whenever it actually had gaps. No alert, no error surfaced, months of silence that looked exactly like "no gaps this week."

**Root cause, two faults stacked.**
1. `runMondayGapDetection(_correlationId)` used the leading-underscore "this param is unused" convention — but the param WAS used, four lines from the end: `executeChannelPost(OPS_CHANNEL, message, null, correlationId)`. That threw a `ReferenceError` while evaluating the call arguments, so the post function was never entered.
2. Even with that fixed, `executeChannelPost` called `say()` unguarded. On cron paths `say` is `null`, so the channel post SUCCEEDED and then the confirmation threw a `TypeError` — and the `catch` called `say()` again, throwing a second time.

Both were swallowed by `catch (err) { console.error(...) }`.

**Why it hid for so long.** The function returns early when `gaps.length === 0`. The broken line only ran on the weeks that had something to report — so the failure was perfectly anti-correlated with anyone noticing. A quiet week and a broken week produced identical output: nothing.

**Takeaways.**
- **`_name` is a claim, not a decoration.** Prefixing a parameter asserts "nothing in this body reads it." If anything does, you get a ReferenceError that only fires on the path that reads it. Grep the body before adding the underscore — a sweep of the other nine `_correlationId` crons found no second instance, but only because they genuinely never use it.
- **An optional callback must be guarded at every call site, including inside the catch.** A `catch` that calls the same possibly-null function it is catching for turns one fault into two and propagates out.
- **`catch { console.error }` on a scheduled job is indistinguishable from success.** Nothing reads Railway logs on a Monday. Any cron whose failure mode is "posts nothing" needs either a heartbeat row or an alert on the empty case — the same silent-failure shape as the 2026-07-28 allowlist and the 2026-08-06 skipped-webhook lessons.
- **A regression test for an invisible bug must be proven to fail against the old code.** Running the new test against `git show origin/main:index.js` failed 7 of 12 checks; the one that passed (`the message actually reaches the channel`) is what confirmed the post itself was fine and only the confirmation threw.
- **Measure the coverage of a signal before designing a workflow around it.** "REVI knows who showed up" was true but only ~39% of the time. The plan's fallback — DM the closer when REVI is silent — would therefore have fired on ~60% of calls, i.e. the manual SOP with extra steps. The dry run caught it before a line of it shipped. A verification step phrased as a *number with a bar* ("if the human-ask count isn't small, the cascade is wrong") is what made the failure visible; "check it looks right" would not have.
- **Positive and negative evidence are not symmetric, and the asymmetry is usually the design.** A REVI recording proves a call happened (16/16 held, 0 no-shows ever had one). Its absence proves nothing (25 of 27 recording-less calls were held). Writing `showed` on proof while refusing to write `noshow` on absence is not timidity — it is the only direction the data supports.
- **Derive the fact from the judgment instead of asking for both.** Attendance is implied by every outcome except `no_show`, so asking "did they show?" *and* "what happened?" asks the same person the same thing twice. Collapsing them removed an entire DM surface that was already built.
- **A guard that has never matched a row is not a guard.** `qualification_snapshot.ghl.cancelled` had been in the cancelled-call filter for weeks and never excluded anything — dash writes the flag at the top level. Nothing failed loudly; cancelled calls were simply nagged. Any predicate over a JSON blob written by another system should be verified against real rows once, or it is decoration.
- **When a test slices source out of a monolith, a new `const` can break a DIFFERENT test.** Adding `GHL_TERMINAL_STAGE_IDS` inside the strike-mover region put a reference to an out-of-slice constant into `strike-rules.test.js`'s extracted block. Constants belong in the block that owns their meaning, which is also the block whose test covers them.
- **A reused row carries its old answers forward — always ask whether a status predates the thing it describes.** GHL reuses the appointment row on reschedule, so a `noshow` logged for a Jul 24 call rode onto the Aug 4 rebooking and sat there while the prospect attended a 74-minute recorded call. The tell is purely temporal: `dateUpdated` four days *before* `startTime`. Attendance written before a call cannot be about that call. 3 of 16 post-cutover terminal statuses were stale this way — and the first version of this feature read all three as settled truth.
- **"Flag it to a human" can be a way of not solving the problem.** The conflict DM felt safe and was the wrong answer: the discrepancy was fully explainable from timestamps already in the payload. Ron asking "how would that be a no-show?" is what forced the actual explanation. Before escalating a contradiction, check whether the data already says which side is stale.
- **A surface that says "reply here" must actually read "here."** The outcome card's footer invited a threaded reply, but the DM handler routed thread replies to the LLM with no parent context — so Max asked "which prospect?" directly under a card that named the prospect. Any message handler that co-exists with metadata-carrying bot messages needs a thread-parent check before the LLM sees the text; the parent's metadata usually answers the question the LLM is about to ask.
- **Read the whole call before diagnosing it — options objects live at the closing paren.** A grep that caught `cron.schedule(task.cron_expression, async () => {` but not the `}, { timezone: 'America/Costa_Rica' })` 400 lines down produced a confident, tabulated, completely false "every dynamic cron fires 6h early" diagnosis — nearly a pointless "fix" that would have ACTUALLY shifted 10 production reports. For any long callback, grep the region between the call's open and close (or the function's tail) before claiming an option is absent.
- **If the reply IS the artifact, "return only the artifact" is a wish, not a guarantee.** The nightly closer nudge's prompt already said "Return ONLY the final reminder text" — the model complied *and then framed it anyway* ("Here is the final reminder text: ---"), and the whole sales team saw the scaffolding. Any cron whose output posts verbatim needs a machine-checked cut, not a politely-worded instruction. The cheap form is a whitelist anchor: declare the deliverable's known FIRST token and slice everything before it (`TASK_LEAD_ANCHOR` / `trimToLeadAnchor`). Note the guard must pass through a reply with no anchor at all — that is a *different* failure (the model produced no deliverable) and belongs to the re-prompt path, not to a silent blanking.
- **Renaming a scheduled task silently unhooks every map keyed by its name.** Renaming "Daily Closer Attendance & Outcome Reminder" → "Daily Closer Outcome Reminder" left a stale `TASK_HEADERS` key, so the task stopped matching its own (short-nudge) validation rule and fell through to the unknown-task 300-char branch. Nothing errored; the rule just quietly stopped applying. Grep the old name across `index.js` before renaming anything in `scheduled_tasks`.

## 2026-08-17 — Max rate-limited himself and dropped a setter's lead claim

**Symptom.** Oscar reacted ✅ on a lead in `#ng-sales-goats`; Max replied
"tried to claim, but GHL update failed: GHL PUT /contacts/faew9KFlhcL4TC0ECiAq →
429: Too Many Requests. Reach out to Ron." The lead stayed unassigned in GHL.

**Root cause.** Not a GHL outage — Max starving himself. The Railway logs line up
exactly: `runAutoStrikeMover starting (mode=LIVE)` at 20:00:02Z, the failed claim at
20:00:24Z, and a *different* claim succeeding at 20:01:04Z once the sweep had moved
on. The sweep pages every card across four stages back-to-back with no delay, then
reads a conversation per card; a human's claim landing inside that window loses the
race for the per-location burst budget. Every GHL call in `index.js` was a bare
`fetch` that threw on the first non-ok status, so one transient 429 killed the write
permanently.

**Takeaways.**
- **A third-party client with no retry is a bug, not a simplification.** 429 and 5xx
  are normal operating conditions, not exceptions. Retry those (backoff, honour
  `Retry-After`).
- ~~never retry 401/404 — they will not come good~~ — **half of this was wrong, see
  the 2026-08-19 entry below.** 404 stands. For GHL, 401 does come good: 18 of 19
  contacts that 401'd did so exactly once in 95 sweeps. It is now retried once.
- **Background sweeps must yield to interactive paths.** A cron that bursts an API
  is invisible until it collides with a human action, and then the human eats the
  failure. Throttle the sweep's *paging* loop, not just its per-item loop.
- **When an action fails recoverably, say the recovery, not "reach out to Ron."**
  The claim emoji is the idempotency anchor and it was never added, so re-reacting
  was always a clean retry — nobody knew.
- **A failure that only `console.error`s cannot be measured.** The dropped-claim path
  now writes a `ghl_lead_claim_failed` row to `agent_activity`, so "how often does
  this happen?" is a query instead of a log scrape.

## 2026-08-19 — GitHub ignores `merge=union`, so a fine PR reads as conflicted and silently skips CI

**Symptom.** PR #59 sat a full day showing `CONFLICTING` / `DIRTY`, and
`gh pr checks` said **"no checks reported"** — CI had never run on it at all.

**Root cause.** `.gitattributes` marks `tasks/lessons.md`, `tasks/todo.md` and
`tasks/project-state.md` as `merge=union` so parallel sessions can both append.
Git honours that; **GitHub's merge engine does not honour gitattributes merge
drivers**. Another session appended to `lessons.md`, GitHub saw two edits to the same
region, called it a conflict — and a conflicted PR does not run checks. `git merge-tree`
reported **0 conflict hunks** for the same merge, which is the tell: when git and
GitHub disagree about a union-merged file, git is right.

**Takeaways.**
- **Trust `git merge-tree`, not the GitHub badge, for repos using `merge=union`.**
  `git merge-tree $(git merge-base A B) A B | grep -c '^<<<<<<<'` gives the real answer
  in one command.
- **`CONFLICTING` silently implies `no CI`.** The dangerous part is not the red label,
  it is that nothing ran. Always check `gh pr checks` separately — a PR can look merely
  stale while being completely untested.
- **Keep `tasks/*.md` appends out of code PRs.** The repo already forbids the inverse
  (a `docs/*` branch must not touch `index.js`); the same separation protects code PRs
  from a docs append making them un-mergeable. Land the docs in a follow-up.
- **Rebasing is a treadmill in an active repo.** `main` took 6 merges from parallel
  sessions during one fix; the first rebase went stale mid-flight. Rebase, verify, push
  and merge in one tight pass, or enable auto-merge and stop chasing.
- **Check `gh pr list` before building anything.** A parallel session had already
  shipped the retry fix; the near-duplicate was caught only because the PR list was
  read first. Four separate collisions happened this session, and one PR merged
  cleanly *because paths differed* — GitHub reported it MERGEABLE while it would have
  created a second, duplicate route rather than a conflict. **Git will not protect you
  from duplicated parallel work.**

## 2026-08-19 — A correct general rule can be wrong for one vendor; measure before adopting it

**Symptom.** The GHL retry wrapper deliberately excluded 401 on the reasoning that
"a 401 will never come good." Sound advice in general — and wrong here, leaving ~20
recoverable failures per month unretried.

**Root cause.** The rule was adopted from first principles rather than from this
system's data. 30 days of `strike_sweep` metadata says the opposite: 401s hit 19
distinct contacts and **18 of them 401'd exactly once** across ~95 sweeps. A genuine
permission or token failure would have failed that same contact every sweep. They were
also load-independent — **0 of 95 sweeps** saw a 401 and a 429 together, and `scanned`
averaged 1528 on sweeps with a 401 vs 1549 without — so it was not the burst limit
wearing an auth mask either. It is GHL's auth layer blinking, ~1 per sweep.

**Takeaways.**
- **Distinguish "this error class is permanent" from "this error class is permanent
  *here*."** The generic rule is a prior, not evidence. One query against stored failure
  metadata settled it.
- **The shape of a failure identifies its cause better than its count.** 20 × 429 and
  20 × 401 looked identical as totals. Bursty-vs-spread told them apart: the 429s landed
  in 2 sweeps, the 401s trickled across 17. That single distinction drove both the retry
  design and the per-status alert thresholds.
- **Retrying a "permanent" error is safe only when bounded.** One retry absorbs a blink;
  a dead token still fails in 2 calls instead of 1, and is caught by a failure-spike
  threshold instead — a real auth outage produces hundreds of 401s, not one.
- **This only became answerable because failures were stored as structured metadata.**
  The same investigation against `console.error` output would have been guesswork. Store
  the failure, not just the log line.

## 2026-08-19 — Slack returns the message source, not the render; and fixtures copied off the screen agree with the bug

**Symptom.** The customer alert fan-out quality check reported a new customer as
having no alert card while the card sat in `#ng-new-client-alerts`, posted in the
same minute. It repeated hourly, to `#ng-fullfillment-ops`, in front of the whole
fulfillment team.

**Root cause.** `GMAIL_ALERT_HEADERS` held the rendered glyphs — `🔔🔔 NEW FLYWHEEL
AI CUSTOMER 🔔🔔`. `conversations.history` returns the message **source**, where
Slack stores emoji as `:bell::bell:`. The filter matched nothing, in every route.
So the content contract evaluated **zero cards** while reporting `0 bad card(s)`,
and no card ever reached the coverage set, so **every** new customer read as
uncovered. The first customer created after the check shipped was the false alarm.

The first fix attempt (#78) read the same symptom as a name-ordering problem —
`client_dashboards` said "Aura Bonilla - Cacao Legal", the card said "Cacao Legal -
Aura Bonilla" — and switched to matching on email. True, necessary, and not the
cause. The next hourly run on the deployed fix still reported the same customer
missing. That second data point is the only reason the real cause was found.

**Takeaways.**
- **Read the wire, not the screen.** Anything a rendering layer touches — emoji,
  `<mailto:a@b|a@b>` link wrapping, `&amp;`, user mentions — differs between what
  a human sees and what the API returns. Pull one real message and look at it
  before writing a matcher against it.
- **Test fixtures transcribed from a screenshot encode the same misreading as the
  code.** 47 checks were green against hand-written glyph fixtures. Copy fixtures
  from an API read, and say in the file where they came from.
- **A filter that matches nothing looks exactly like a clean system.** `0 bad
  cards` was true and meaningless. When a check can report "nothing wrong," it
  needs a path that proves it actually examined something — a positive-control
  fixture in the test is the cheap version.
- **Verify a fix against the next live run, not against the test suite.** #78's
  tests were green and its reasoning was correct; production said otherwise one
  hour later.
- **A standing condition is a daily note, not an hourly alarm.** The same check
  posted every hour because a channel it could not read counted as something to
  say — and the remediation was a Slack invite, not a deploy. Identical hourly
  alerts with nothing actionable are how a channel gets muted, and a muted channel
  hides the real gap too. Suppress on the clock (stateless), not in a memo that
  resets on every deploy.

## 2026-08-19 — Won-handoff notes: reusing a join contract for the wrong question
- **The same two records can be joined for different questions, and the right
  rule differs per question.** The 36h appointment↔recording join exists to
  PROVE a call happened (attendance). Reusing it to FETCH that call's context
  looked like reuse and was a bug: dash attaches a won outcome to the prospect's
  LATEST appointment, so the appointment date is not when the closing call
  happened. Fernando Corella won Aug 6 against an Aug 12 appointment with the
  real call on Aug 4 — missed by 8 days. Ron's framing is the rule: "sometimes
  the prospect does not close the deal right there in the call, but later on
  follow up — however, we need the context of the call anyways." Before reusing
  a matcher, restate the question it was built to answer.
- **A dry run must never write state.** The no-recording path wrote its
  `gave_up`/`no_recording` markers regardless of mode, and `gave_up` is
  terminal — so merely PREVIEWING sealed 3 deals out of the first live sweep
  (confirmed: 3 markers written 15:00Z, deleted by hand afterwards). If a mode
  is called dry-run, gate every write behind it, not just the obvious one.
- **"Ambiguity skips" was the wrong default for multi-call sales.** The opp-row
  fallback refused to pick when a prospect had >1 recording. Multi-call sales
  are normal; the LAST call before the win is the answer, not a reason to bail.
- **A handler that can receive a threaded message must read the thread, or it is answering a different question.** Max's DM handler ignored `thread_ts` entirely: Ron replied inside a report thread and got an answer about the unrelated conversation in the main DM, posted at channel level. The tell is that the reply was *coherent* — it was a good answer to the last thing in the flat history. This is the general form of the 2026-08-18 outcome-card lesson ("a surface that says 'reply here' must actually read 'here'"), and the general form is the one that matters: any handler that feeds an LLM a flat per-user history will confidently answer the wrong conversation the moment Slack gives it a second one. Thread context has to *outrank* the history, not sit beside it.
- **"Everywhere" for a Slack bot means every thread surface, not every message.** Ron asked for thread awareness in "DMs, private, public channels, mentions — all places where a thread can take place". Read literally as "answer everything everywhere", that turns the bot into a firehose in every channel it is a member of. The line that actually matches the intent is *threads he is already in*: he carries on his own conversations and stays out of other people's. Worth stating the narrowing explicitly rather than shipping either extreme silently.
- **Widening a handler's entry condition moves every side effect that sits above the new gate.** Letting the channel handler see thread replies workspace-wide put `checkApproval` and the "you're not on Max's roster" rejection in front of messages in channels he had never spoken in — non-roster people would have been told off in threads that were none of his business. When a guard clause is relaxed, re-read everything between the old guard and the first reply, not just the reply.
- **Two Slack listeners can match the same event.** `app_mention` and `slack.message` both fire for a tagged message in a channel the bot is in; the moment the message listener stops filtering that case out, every tag gets answered twice. A tiny TTL claim keyed on `channel:ts`, taken before the first thing that can reply, is order-independent and cheaper than reasoning about which listener Slack dispatches first — which is not something the docs promise.
- **When extracting shared code, ask which side effects were paying for the old trigger.** Lifting the thread block out of `app_mention` would have run two LLM calls (report-lesson + client-context extraction) on every thread reply everywhere instead of on explicit tags only — quietly multiplying cost and inventing "lessons" out of follow-up questions. A refactor that changes *how often* code runs is a behaviour change wearing a refactor's clothes; gate the side effects on the original trigger unless the wider firing is the point.
- **A shared retry wrapper only helps the call sites that actually use it.** `ghlFetch` — with its evidence-backed single-retry for GHL's transient 401 "auth blink" — already existed when the outcome loop was written, but every new GHL call in it used raw `fetch`. The first live appointment-status sweep then wrote **0 of 6**, all 401, and the identical PUT with the identical token succeeded by hand an hour later. When adding calls to a service that already has a hardened client, grep for the wrapper before writing `fetch(` — the protection is opt-in and silence is the failure mode.
- **"Permissions problem" is a satisfying diagnosis and a lazy one.** A uniform 401 across six writes looked exactly like a missing token scope, and that is what I reported. It was wrong: same token, same endpoint, same appointment returned 200 an hour later. The cheap disproof — re-run the exact failing call — costs one request and should come *before* telling anyone to go change account settings.
- **A retraction is a claim too, and needs evidence that reproduces.** The entry above ("Permissions problem is a satisfying diagnosis and a lazy one") retracted a correct diagnosis. On 2026-08-20 the same PUT, with the same token, on the same appointment, returned `401 "not authorized for this scope"` again — 4 of 4 writes, each already retried once by `ghlFetch`, 8 refusals. Ron ticked `calendars/events.write` in GHL and the identical request came back `422 "appointmentStatus must be a valid enum value"`. The scope really was missing, for a day and a half, while the sweep wrote nothing. Whatever produced that by-hand 200 on 2026-08-19, it was not this endpoint with this token — most likely it was never actually executed. Retracting a diagnosis on a single unreproduced observation is the same error as making one, in the more expensive direction: it also rewrote the alert copy to send the next reader hunting a blink.
- **Read-vs-write asymmetry inside a single run beats "transient" as an explanation.** The evidence was in the run all along: the calendar READS succeeded (40 considered, 2 skipped as already-terminal — only reachable by reading a real status back) while every WRITE was refused on scope. A transient auth blink does not sort itself by HTTP verb across two days. Before accepting "transient", ask what the same token did successfully in the same window; a permission gap is verb- and resource-shaped, an outage is not.
- **Test a write scope without writing anything: send a deliberately invalid value.** `PUT …/appointments/{id} {"appointmentStatus":"ng_probe_invalid_status"}` returns `401` if the scope is missing (auth is checked before validation) and `422` if it is present — the probe answers the question, mutates nothing, and needs no cleanup. This is the cheap disproof the entry above asked for, in a form that is safe to run against production data.
- **A GHL scope change takes a few minutes to reach an existing token — and does not regenerate it.** The first probe after Ron added the scope still returned 401; five minutes later, 422. The token string was unchanged, so nothing needed updating in Railway or `.env` and no redeploy was involved. Do not conclude "the checkbox did nothing" from one immediate retry, and do not go recreate the integration before waiting.
- **2026-08-20 — "merged" in chat is not merged on GitHub; and deleting a head branch closes its open PR.** Ron said PR #103 was merged; the session deleted the remote feature branch per rule 5 — but the merge had never landed (`state: CLOSED`, `mergedAt` empty, `main` unmoved), and GitHub responded to the branch deletion by **auto-closing the open PR**. Recovery was clean only because the commit survived in the session's worktree: re-push the same branch, `gh pr reopen`, re-verify checks. The rule that would have prevented it already exists ("verify state right before touching git") — the miss was scoping it to *local* state. **Pattern:** before `git push origin --delete <branch>`, require proof of merge from the remote itself — `gh pr view N -q .mergedAt` non-empty, or the merge commit visible in `git log origin/main` — in the SAME command as the deletion. A user saying "merged" (or a UI that looked like it) is a claim about the remote, not evidence of it.
- **2026-08-21 — Max's in-thread "On it — I'll filter that out going forward" was a hallucinated commitment; only a code PR stops deterministic cron output.** Ron asked Max to suppress QA test leads from the unclaimed-lead nag; Max promised a filter and the nag kept firing (11:30, 12:30, 14:00) because the nag is plain cron code Max cannot modify — his promise changed nothing and read as a lie to the team. **Pattern:** when Max conversationally promises to change how a *scheduled/deterministic* output behaves, treat that as an open bug report, not a resolution — the fix must land in index.js via PR. Worth a future guardrail: teach Max's system prompt to say "I'll flag this for Ron/engineering" instead of promising self-modification he doesn't have. Related: name-based suppression filters that HIDE data must match whole words, not substrings, and must log every suppression (same silent-blind-spot reasoning as the Adrian RM 11-day miss).
- **2026-08-21 — The "CI names its test files explicitly" lesson is dead; ci.yml globs `test/*.test.js` now.** The recipe-standard skill and the unattended registry both still warned that a new test file must be added to ci.yml by name or it never runs. Verified while shipping PR #109: the workflow deliberately switched to a glob (its own comment says the explicit list kept forgetting files), so `test/open-deal-followup.test.js` ran in CI with zero workflow edits. Registry corrected. Pattern: a lesson about a specific file's contents carries an implicit as-of date — before acting on one, read the file it describes; the codebase fixing the root cause is what lessons cannot see on their own.
- **2026-08-22 — "Tomorrow" is not a cron field: compute the weekday before promising a firing time.** A session shipped a weekdays-only cron on a Thursday evening, told Ron the first dry run was "tomorrow 10 AM", and scheduled its own verification for Friday—except the merge landed late Thursday CR and "tomorrow" was actually Saturday by the session clock's UTC date, so the verifier woke up on a weekend hunting a `1-5` cron that correctly hadn't run. Ten minutes of false-alarm diagnosis (empty logs, empty activity rows, wrong-Supabase detour) for a date-math slip. Pattern: whenever stating when a schedule fires next, derive the day-of-week from the cron expression + timezone explicitly (a `date -d` one-liner or the DB's `to_char(now() AT TIME ZONE 'America/Costa_Rica', 'Dy')`), and cross-check any "tomorrow/today" wording against it. Corollary confirmed the same morning: absence of a `1-5` cron's run on a weekend is health, not failure — check the day before diagnosing.
- **2026-08-24 — Before mass-mutating data, measure what it IS. The "299-deal backlog" was 263 rows of frozen import history.** Ron approved a bulk-triage of the open-deal book and the instinct was to start writing `lost` to hundreds of rows. Grouping by `source` first took ten minutes and dissolved the whole task: 263 of 299 were pre-cutover iClosed rows with no GHL card behind them (107 from one import on 2026-05-19; one prospect literally named "Prueba"). The fix was a `WHERE` clause, not a migration — and the irreversible write that was nearly made would have polluted lost-reason analytics with test records. **Pattern:** when a instruction implies a large or irreversible write, the first action is a characterising query (`GROUP BY source/date/linkage`), not the write. If the data has a shape nobody predicted, the task usually changes. Corollary: a number that surprises you (299 open deals for 3 closers) is a hypothesis about the data, not a fact about the business.
- **2026-08-24 — A new function that reads a shared table must inherit the filters its siblings already apply.** `fetchOpenDeals` queried `revops_sales_outcomes` without the `GHL_CUTOVER_ISO` floor that `fetchDueSalesCalls` had carried since the cutover, so the sweep treated pre-migration history as a live book and would have carded six un-actionable ghosts on its first live day. The gate existed, was documented, and had a comment explaining exactly this failure mode — it just wasn't copied. **Pattern:** before shipping a query against a domain table, grep for every other function reading that table and diff their `WHERE` clauses against yours. Each divergence is either a deliberate decision worth a comment, or a bug. Same class as the `merge=union` and `TASK_HEADERS` lessons: the guardrail usually already exists somewhere in the file.
- **2026-08-24 — Two silent-failure gotchas, both found in production, both invisible to `node --check` and to green tests.** (1) **Node's `fetch` has no default timeout.** A GHL request that never answered blocked its caller for the entire 600s cron budget, produced zero log lines, and was abandoned — indistinguishable from a hang anywhere else in the job. Any outbound HTTP in an unattended job needs an explicit `AbortSignal.timeout`, and the timeout should be retryable like a 5xx. (2) **`node-postgres` returns `timestamptz` as a Date OBJECT, so `String(date)` is `"Mon Jun 29 2026 …"`** — sorting those with `localeCompare` orders by weekday name, then MONTH NAME, putting `"Jul"` before `"Jun"`. Ages computed with `Date.parse` were correct, so nothing looked broken; only the ORDER was wrong, and the order was the product. Compare timestamps as instants, and write the fixture with real Date objects — ISO strings sort correctly and hide the bug.
- **2026-08-25 — A PR left open while main moves will not merge: `BEHIND` is a ruleset block, not a conflict.** PR #114 was green, MERGEABLE and two days old; `gh pr merge` refused it with "requirements have not been met" and no obvious reason. `gh pr view --json mergeStateStatus` returned `BEHIND` — the ruleset requires branches be up to date with `main`, and seven PRs had landed since. The fix is a rebase, not `--admin`. **Pattern:** when a merge is refused but `mergeable` is `MERGEABLE`, read `mergeStateStatus` before reaching for a force flag — `BEHIND` means rebase, `BLOCKED` means a required check or review, `DIRTY` means a real conflict. And rebasing a stale branch is never just a fast-forward: re-run the full suite afterwards, because the branch was tested against a `main` that no longer exists (here index.js had changed under it in four places).
- **2026-08-25 — A behavioural constant enforced at more than one call site needs a test pinning BOTH the value and the indirection.** `OPEN_DEAL_CARDS_PER_CLOSER_PER_RUN` gated two branches of the sweep and had no assertion at all, so a future edit could hardcode a literal at one site and leave the constant lying about what the system does — the divergence would be invisible to `node --check`, to every existing test, and to review. The added check asserts the value, a sane range (it is a burst guard, so 1–10, not an arbitrary quota), and that every enforcement site reads the constant rather than a number. **Pattern:** grep the constant's own name before shipping a change to it; if it appears at N call sites, the test must prove all N still reference it.

- **2026-08-26 — `bot_id` means "a bot posted this", never "*we* posted this". Identity checks must compare a specific id.** `isMaxMessage()` treated any `m.bot_id` as Max's own post, so every other app in the workspace — Make, above all — was indistinguishable from him. The blast radius was nothing like the size of the line: Max claimed ownership of every Make booking card thread and answered every human reply in it, the learning loop extracted "report lessons" from Make's text, and thread transcripts rendered app posts as `Team Member`. It read as a *behaviour* problem ("Max is too chatty") for as long as nobody checked the predicate. **Pattern:** any "is this mine?" test against a third-party payload must compare against a concrete identity resolved from the platform (`auth.test` → `bot_id`), not against the mere presence of a type marker. And resolve that identity **before** opening the event socket — resolving it after `start()` leaves a window where events are handled with the bot's own identity unknown. When it cannot be resolved, prefer the answer that makes the agent do *less*.
- **2026-08-26 — When an agent is "too chatty", check what it thinks it is replying to before touching the prompt.** The instinct on "Max responds to every thread with no value added" is to write a system-prompt rule telling him to be more selective. That would have been a slow, unverifiable fix layered on top of a live bug, and it would have failed: he was not choosing to speak, he was being *told* every Make thread was his own conversation. **Pattern:** for any "the agent behaves badly" report, first read the gate that decides whether it speaks at all and confirm the inputs to that gate are true. Prompt tuning is the last resort, not the first — and when a deterministic gate and a model judgement are both warranted, let the gate narrow the candidates and the model decide only within them (here: gate → "could plausibly be for Max", model → `NO_REPLY` for the rest). Log the model's silences; a suppression nobody can count is indistinguishable from a handler that crashed.
- **2026-08-25 — A source-level test that slices the wrong range passes forever and guards nothing.** The check "the digest makes no GHL calls" was written as `SRC.slice(fnStart, SRC.indexOf('cron.schedule', fnStart))` — but the cron registrations sit hundreds of lines later, so the slice swallowed several unrelated functions that legitimately call `ghlFetch`, and the assertion failed for a reason that had nothing to do with the digest. Had the polarity been reversed (asserting presence rather than absence) it would have passed forever while checking nothing. **Pattern:** any test that slices source by markers must assert the slice itself — a length bound, or that the boundary marker was actually found — and must be made to fail on purpose before it is trusted. The extraction tests in this repo all read to a `// ─── end …` marker for exactly this reason; ad-hoc boundaries need the same discipline.
- **2026-08-25 — When a filter changes what a table means, every consumer that compares against an external system needs re-deriving, not just re-reading.** Flooring `fetchOpenDeals` on `GHL_CUTOVER_ISO` (#120) silently invalidated the digest's GHL cross-check: it compared GHL's Open-Deal stage, which still contains every pre-cutover card, against a portal book that now excludes them, so it would have reported ~28 false "logged outside Max" every week. Nothing errored; the number was just wrong. **Pattern:** after narrowing a query, list every other computation that joins that result against a system with different scope, and re-derive each — a cross-system check is only meaningful when both sides describe the same population. A comparison that survives a scope change without being revisited is a false alarm waiting for a schedule.

- **2026-08-26 — `say` is a surface, not a person. A handler shared between DMs and channels must be told which one it is.** `handleDraftReply` was written when drafts only happened in DMs, where `say` *is* the private channel to the requester. Once the same function ran from the channel and `app_mention` handlers, the identical line became a broadcast — and what it broadcast was specifically the content that had been routed for approval *because* it was not safe to publish. Nothing in the type of `say` changes between the two; only the caller knows. **Pattern:** any shared helper that emits sensitive content must take an explicit surface flag rather than infer one, and that flag defaults to the **private** value so a call site added later fails closed. Grep for the sibling paths before shipping the fix — `handleSetterReview` had the same bug and had simply never been triggered from a channel yet. The correct implementation was already in the repo (`promoteDraftToRon` DMs the body and acks without it); the fix was making two paths match a third, not inventing anything.
- **2026-08-26 — A post-mortem written from the symptom will name the wrong cause; re-derive it from code before acting on it.** The PR #127 note recorded this leak as Max "narrating instead of emitting the sentinel" — a plausible read of the Slack transcript, and wrong. Acting on it would have meant tightening prompt instructions against a model that was already behaving correctly, leaving the actual defect shipped and the "fix" unfalsifiable. Reading `handleDraftReply` took two minutes and the leaked string was sitting in it as a template literal. **Pattern:** when a hand-off note attributes a failure to model behaviour, treat that as a hypothesis and find the code path that produced the exact observed output before changing anything — an output you can find verbatim in a template literal was never a model decision. This applies to notes written by an earlier session of your own.

- **2026-08-26 — "Zero rows" is a finding, not a clean bill of health. Ask why the table is empty before concluding nothing is wrong.** The audit was looking for *poisoned* report-lessons and found none — which reads like good news until you notice the table has **no rows at all, in either direction, since the feature shipped in April**. A learning loop that has never learned anything is a worse outcome than one learning the wrong things, and it is far quieter: nothing errors, no alert fires, the reports just quietly carry no lessons and look exactly like reports that had nothing to learn. **Pattern:** when a write path returns an empty result set, distinguish "the condition was never met" from "the condition can never be met" — reconstruct one real event that *should* have produced a row and prove the row exists. Here the Aug 18 thread was a textbook trigger (Max-rooted report, Ron tagging with a factual correction) and produced a sibling row but not the lesson row, which located the always-false predicate in one step. Features listed as "verified built" deserve this check specifically: nobody re-tests what the docs already call done.
- **2026-08-26 — Prose in a prompt rots silently; a test is the only thing that makes it fail loudly.** Max's system prompt carried an offer catalog killed 13 days earlier, and nothing anywhere could notice: `node --check` passes, every test passed, review reads it as plausible English. It surfaced only because a build brief in a *different repo* happened to list it as an overdue task. The prompt is the highest-leverage text in the repo — Max briefs the team daily and closers borrow his language, so a wrong price there reaches a prospect through a human, which no output filter catches. **Pattern:** any prompt text that encodes facts with an external source of truth (prices, SKUs, team roster, legal terms) needs an assertion tying it to that source, and the assertion must cover **both** directions — the live facts are present *and* the retired ones are absent. Watch the guardrail trap: a prompt legitimately names dead offers so the model can refuse them, so "must not appear" has to be asked of the prompt **minus** the refusal block, or the guard fights the guardrail. Same family as the TASK_HEADERS and PREAMBLE_GUARD lessons: when prose instructions are load-bearing, machine-check them.

- **2026-08-27 — Check repo visibility BEFORE writing any business fact into source. `gh repo view --json visibility` is two seconds.** Closing an overdue north-star item by pasting the locked price catalog into Max's system prompt felt like pure progress: it was the documented required change, sourced from plan-of-record, tested, reviewed and merged. It also published internal deal structure to the open internet, because **ng-agent is public and the repo the catalog came from is private** — a fact recorded in memory and never checked at the moment it mattered. Nothing in the task framing mentioned visibility; the north-star brief says "internal-only by design", which describes the *agent*, not the *repo*. **Pattern:** treat "which repo is this, and who can read it?" as a precondition for committing any price, contract term, client name, credential-adjacent value or strategy detail — the same reflex as checking the branch before committing. And when a request would move confidential data (here: "make the test read the catalog from the strategy repo", which meant vendoring a private catalog into a public repo), the right first move is the visibility check, not the implementation. The remedy is also asymmetric and worth knowing up front: git history is effectively permanent once public, so prevention is the only real control.
- **2026-08-27 — Point the guard at the whole blast radius, not just the file you were thinking about.** The test written to keep prices out of `index.js` was extended to scan `scripts/` too, almost as an afterthought — and immediately failed on the sync script I had just written, which hardcoded the entire catalog and would have defeated the change it existed to implement. It then failed twice more on things no reviewer would flag: **code comments explaining the leak by quoting the leaked numbers**, and a truthiness bug where a whitespace row counted as a valid empty catalog. Three real defects, all mine, all in the change that was supposed to fix the problem. **Pattern:** when the invariant is "X must not appear anywhere", enumerate *everywhere* that ships — every tracked source file, not the one file in focus — and have the failure name the offending file so the fix is one step. Comments and docs are shipped text and count. And write the guard before believing your own implementation: I would have shipped all three defects, in the PR whose entire purpose was preventing exactly this.

- **2026-08-27 — Before recommending an infrastructure setting change, check what that setting is currently load-bearing for.** "Make the repo private" was offered twice as the clean fix for a public-repo data exposure, and it was wrong: on GitHub Free, rulesets exist only on public repos, so the change would have silently removed PR-required, required-status-checks, force-push and deletion protection from a branch that auto-deploys to production. Nothing warns you — the ruleset simply stops applying, and the repo looks fine. The recommendation was made from the security angle alone, without asking what else depended on `public`. **Pattern:** a settings change is a change to every invariant that setting hosts. Before proposing one, enumerate what currently enforces the repo's guarantees (`gh api .../rulesets`, branch protection, required checks, deploy integrations) and verify each survives — and prefer *proving* it on a comparable object over reasoning from documentation: four sibling private repos returning 403 settled the plan question in one command, where "I think Free might not support this" would have stayed a guess. Also worth separating in your own advice: what a remedy prevents going forward versus what it retracts. Here it retracted nothing — the data was already public — which alone should have lowered its priority against the cost.

- **2026-08-30 — Fixing the cause you found is not the same as fixing the feature. Trace the whole chain before declaring a loop alive.** PR #127 corrected the predicate that stopped report-lessons ever being written, and that was reported as reviving the learning loop. It was not: extraction still only ran on `app_mention` (never delivered for DMs), the two reports whose lessons were read most were themselves DMs, and the id written did not match the id read for six of the sales reports. Each defect alone was sufficient to keep the loop dead, and the first one masked the rest — with zero rows, there was nothing downstream to observe. **Pattern:** for a read-write feature, verify the **whole** chain before claiming it works — who writes, with what key, who reads, with what key, and on which surfaces each runs. Ask specifically "can the writer ever fire for the thing the reader reads?", because a read whose writer lives on an unreachable code path fails silently and forever. And when a fix is deployed but the triggering event has not occurred yet, say **"deployed, unproven"** and name the event that will prove it — not "fixed".
- **2026-08-30 — Mutation-test the guard, not just the code; a passing assertion can still be blind.** The new test asserted that every report id READ has a WRITER — the check designed to make the dead-read defect impossible. It passed, and it was insufficient: reverting one of the two dynamic-cron reads to channel scope scored **zero failures**, because the id set still matched via the *other* read. A set comparison cannot see a regression that preserves the set. Only mutating the code and watching the suite stay green exposed it; the fix was to pin the **count** and ban channel variables in the call outright. **Pattern:** after writing a guard, reintroduce each defect it claims to prevent and confirm it goes red. Aggregate assertions (sets, "contains", "at least N") are the ones most likely to pass while blind — prefer exact counts and structural position checks where the invariant is really about *every* site, not *some* site.

- **2026-08-31 — Autonomy is earned by the guardrails being code, not the model being trusted.** "Full autonomy, no dry run" was shippable in a day ONLY because every safety property is a deterministic, testable function: evidence dates are parsed and counted (a model can assert "3 weeks" in one breath — one date claimed three times is one day), the nightly action cap is a hard integer, dedup is a timestamp comparison, and the action vocabulary is a Set. The LLM never posts raw to a team surface: the brief's factual sections are built by code, the interpretive sections are parsed through a line protocol, and generation failure degrades to an honest in-place sentence rather than a silent skip or posted garbage. **Pattern:** when granting an agent autonomy, put every property you would want to assert in an incident review into pure functions FIRST, pin each with a test, and mutation-verify each one actually fires when removed. The prompt states intent; the code enforces it. Corollary: make the autonomy *visible* — every auto-action lands in an audit DM and the weekly brief's ACTIONS ALREADY TAKEN section, because invisible autonomy is indistinguishable from a rogue agent the day something goes wrong.
- **2026-08-31 — A mutation harness can lie in the same direction as the tests it checks: count crashes as red.** Two guardrail-removal mutations reported "0 red" — they had crashed the test file (TypeError on `dropped[0].reason` when the drop never happened) and the counter only greps lines starting with FAIL, so a crash read as a clean pass. The guardrails were fine; the meta-layer was blind, in exactly the way that would have let a future regression through. **Pattern:** a mutation run has three outcomes — red, green, and CRASH — and CRASH must be treated as red (something detected the mutation, just not gracefully). Grep exit codes, not only output lines. And write assertions with optional chaining (`d.dropped[0]?.reason`) so a missing element FAILS the check instead of throwing past the remaining checks — a thrown test stops counting everything after the throw, which under-reports by an unknown amount.

## 2026-08-31 — A duplicated allowlist is a scheduled outage; a content check cannot see what was never ingested

**What happened:** five days of one setter's GHL bookings never reached `revops_appointments` and no check fired. The new ONLY RON calendar was in NONE of the three hardcoded sales-calendar lists (dash webhook allowlist, dash hydration search, ng-agent appt-status sweep) — each a copy of the same fact, each maintained by hand, and the codebase even carried a comment (2026-08-18) listing ONLY RON as a sales calendar while the lists beside it disagreed. The env-gated drift check (`GHL_SALES_CALENDAR_IDS_EXPECTED`) that would have caught it was never armed — a check that exists but is off is indistinguishable from no check.

**Patterns to keep:**
1. **Derive shared facts from their source of truth, don't copy them.** The calendar set now comes live from the GHL calendar group at both dash call sites; the static list survives only as a fail-closed floor. When a fact must exist in two places, one of them should be a machine-checked mirror of the other — and the checker must be on by default, not env-gated off.
2. **Every ingestion pipeline needs one check that starts from the OTHER side.** All our checks walked ingested rows, so never-ingested data was invisible by construction. `runGhlRevopsReconciliation` reads GHL first and asks "where is your row?" — copy this shape for any source→DB pipeline (`diffGhlEventsAgainstRevops` is the reusable pure diff).
3. **"The workflow fired" ≠ "the data arrived usable."** GHL executed the webhook for every missed booking — but mobile-app-created appointments ship contact-only payloads with no appointment object. Verify pipelines against data produced by REAL user paths (mobile manual booking), not only the path your own systems exercise (widget bookings) — same lesson as the #144 `bodyText` HTML bug, one week apart.
4. **A report window must anchor to its cadence, not the calendar day.** Any digest that runs at H o'clock and counts "today" has a dead zone from H to midnight, permanently. Window = last-run → now (overlap is fine, holes are not) — `computeEodBookedWindow` is the reference.

- **2026-08-31 — A report that concatenates accumulated data is a report nobody reads (gap-report grooming, [PR #160](https://github.com/neurogrowth-cr/ng-agent/pull/160)).** The Monday gap report was correct and complete, and Ron's verdict was *"nobody is going to read this... I'd rather not post anything."* Correct-but-unread is net-negative — the channel learns to skip Max's posts. The two anti-patterns to never repeat on any report surface: **(1) never render a raw list when a count tells the story** (20 blocked activity titles → "20 steps blocked, oldest is X"); **(2) never join accumulated knowledge rows into output** — date-suffixed keys like `client:<slug>:<date>` produce near-duplicate restatements *by design*, so joining `getClientContext()` results multiplies the same sentence five ways; take the newest row and clip it. Ron's format bar, now standing policy for every Max surface: flowy sentences under real bold headers with blank lines, no `|`/`·` fragment chains, no per-line emoji tags, and a **real data point** (the week-streak counter turned "Capital Brokers is blocked again" into "12th week on this list" — the difference between noise and an escalation case). Enforce format in code with extract-tests, not in prose guidance — same lesson as the game-plan brief (PR #149), reconfirmed. And when a chronic item repeats N weeks unchanged, the report should stop describing it and start asking for a decision.

- **2026-08-31 — Known state is not news: report transitions, not standing rosters (gap report v2, [PR #162](https://github.com/neurogrowth-cr/ng-agent/pull/162)).** PR #160 groomed the *format* (one line per client, counts over dumps) and Ron still flagged it the same day: re-listing clients everyone knows are customer-blocked is noise even when each line is short — *"team already knows it... remove noise and only focus on signal."* The durable rule for every recurring Max surface: **the unit of report is the delta, not the roster.** Diff this run against a persisted state row; name only what changed (new, crossed a threshold, resolved) plus what is on *our* side to fix (stale assignees, missing blocker notes); collapse unchanged known state to a count with a pointer to the on-demand tool; **post nothing when nothing changed** — silence is a feature that keeps the channel trusting the reports that do arrive. Threshold asks (escalate-or-close at 60 days) fire **once at the crossing**, not weekly — a repeated ask trains people to ignore it. Two implementation disciplines that made this safe: persist state on successful post *or* clean skip but never on a failed post (otherwise a Slack outage silently eats a week's transitions), and suppress transition phrasing on the first run (a fresh baseline is not "8 new clients"). Related: daily EOD already had this idea (`getPortalAlerts` daily mode drops standing blocked) — the weekly report just never inherited it.

- **2026-09-01 — When verifying an audit trail, check the thing the note claims happened, not just that the note itself posted.** The pattern-reflection audit post in #ng-pm-agent said "Created P1 Notion task: X" twice. Trusting that line would have been trusting the LLM's own report of its actions — exactly the failure mode the whole guardrail system exists to prevent elsewhere. Ran `notion-search` for both titles before reporting the run as verified; both existed, in Operations Tracking, with the evidence dates in the note as specified. **Pattern:** an audit log entry is a claim, not a fact, until the claimed side effect is independently confirmed in the system it claims to have touched — especially for a newly-shipped autonomous-action path on its first live run, where "the code posted a message saying it worked" and "it worked" have not yet been shown to be the same thing.

- **2026-09-01 — A monitor's non-findings must never be able to make it speak ([PR #166](https://github.com/neurogrowth-cr/ng-agent/pull/166)).** The cron liveness audit reported three brand-new crons as "never logged" under a ⚠️ header, while its own body correctly explained each was not due yet. The wording was honest and the alarm was still wrong: the two weekly ones would have raised the same ⚠️ every morning for a week with nothing behind it. The file's own comment already knew the stakes — *"an audit that posts every day teaches you to skim it"*, and a muted audit is worse than none because it still looks like coverage. **Pattern:** when a check can produce a "this is fine, here's why" result, that result must be excluded from the count that decides whether to post, not merely worded gently inside the post. Same bar as the report grooming rule: name the delta, not the roster. **Second pattern, the more dangerous half:** when adding a "not a problem yet" exemption, ask what happens if the excusing condition renews forever. Here the exemption was scoped to `process.uptime()`, and a job that has never succeeded is invisible to the staleness check by construction — so on a service that redeploys often, a weekly job that had never once worked would be excused indefinitely. **An exemption needs a clock that a restart cannot reset**; this one now also measures how long the audit itself has observed the job silent, read out of its own activity history. **Third:** that history-derived backstop reads a field the audit writes (`output.silent`). Narrowing that field to just the findings would have looked like a tidy-up and silently disabled the backstop with no test failing — so it is pinned by an explicit source-level test with a comment saying why.

- **2026-09-18: a "done" marker is a claim about the past, not a guarantee about the present ([PR #206](https://github.com/neurogrowth-cr/ng-agent/pull/206)).** Max stamped Danny Gómez's outcome card `confirmed` after a successful insert, then treated that state as permanent. A day later dash legitimately deleted the row (stale no_show after the appointment moved), and Max's own marker made the call unanswerable: the cron skipped it, the card ignored taps, and only Ron's escalation kept counting, 14 times. **Pattern:** when Max records that it wrote something to a system it does not own, the marker must be re-validated against that system before it is used to suppress work. Another writer can undo the row at any time. **Second pattern:** an escalation that keeps firing while the person being escalated has no way to act is a bug in the loop, not a discipline problem. Before blaming the closer, check that the action surface still works. **Third pattern:** the first theory (dash silently deletes outcomes) was wrong, and one query against `ghl_webhook_deliveries` showed it. Read the audit trail before designing a fix for a suspected cause.

- **2026-09-20: a write path with no test that reaches the database is untested, however many tests surround it ([PR #208](https://github.com/neurogrowth-cr/ng-agent/pull/208)).** `promoteOpenDealOutcome` shipped with five SQL placeholders and four values, and failed on its first real call and every call after for three weeks. The feature had a full test file, but it covered the pure decision functions around the query and never the query. **Pattern:** when a test cannot run the SQL, check it statically. Counting placeholders against bound values is cheap, needs no database, and would have failed this PR on day one (`test/sql-placeholders.test.js` now does it for every inline query). **Second pattern:** a failure marker must never double as a completion marker. The warning stamp meant "the write failed", and the handler read it as "this card is handled", so one bug became a permanently dead card. A retryable failure and a finished action need different signals. **Third pattern:** an error message written for one cause misleads when it fires for another. "Tell Ron the outcome write path is down" sent a code bug looking like an outage. When a catch-all reply names a specific cause, it is wrong for every other cause.

- **2026-09-20: "verified" has to mean verified against the thing that can refuse you ([PR #211](https://github.com/neurogrowth-cr/ng-agent/pull/211)).** #208 fixed a real bug, passed 46 test files, and was reported to Ron as working. His next tap failed, because the database role behind the write had never been allowed to run it. Every check had gone through a fake pg client, which says yes to everything. **Pattern:** for a write path, the systems that can refuse are the database (grants, constraints, RLS) and the API on the other side. A test that replaces them proves the code's shape, never that the write is permitted. Say "unit-tested" when that is what it is, and keep "verified" for a run against the real refuser. **Second pattern: stacked failures hide each other.** The parameter bug failed before the query left the process, so the permission error behind it was invisible for three weeks. After fixing the first failure on a path that has never once succeeded, assume there is another one and go look before announcing. **Third pattern:** production can be probed safely. A single transaction that does the work and ends in a deliberate exception rolls back everything, DDL included, and the exception message carries the results out. That is a real test against real grants and real rows with nothing left behind.
- **2026-09-20: when a report looks wrong, audit the block it was handed before the prompt, and treat every unpaged read of a growing table as a bug with a date on it ([PR #210](https://github.com/neurogrowth-cr/ng-agent/pull/210)).** The Setter Leaderboard said 9 calls were waiting on closers. The model had copied its data block faithfully; the block was wrong in three independent ways. (1) A state with no bucket lands in the default bucket: cancelled calls had nowhere to go, so they became "pending", and "pending" was then narrated as a closer failure. Any tally whose buckets do not add up to the total by construction will misfile whatever it was not told about, so the test now asserts the sum. (2) `setter_claims` crossed PostgREST's 1000-row cap sometime in September. The read was oldest-first, so the rows that disappeared were the newest and most relevant, and the fallback (GHL booker) produced a plausible answer instead of an error. Nothing failed; two calls just changed owner. A `.select()` with no `.range()` on a table that grows every day is correct only until it is not, and it will not say when. (3) The prompt explained a number the code did not mean: "(from N distinct leads) means a prospect rebooked" was true of the intent and false of the implementation, which dropped email-less prospects. When a prompt gives the model a reason for a number, that reason becomes a claim in a public post, so it has to be true of the code, not of the design. Working order that found all three fastest: tally the source rows by hand, compare to the block, then ask the upstream system (GHL status, `ghl_webhook_deliveries`) about each row that looks undecided.

- **2026-09-21: a bucket is a policy decision, so ask what the business calls the thing before inventing a neutral name for it ([PR #214](https://github.com/neurogrowth-cr/ng-agent/pull/214)).** In #210 cancelled calls were pulled out of "pending" into their own "cancelled" bucket, outside the show rate. That was accurate and still wrong: Ron's definition is that a booked call which does not happen is a no-show, whoever cancelled, so the honest-looking neutral bucket was flattering the show rate by 14 points. The data can tell you a row is not pending; it cannot tell you what it counts as. Two guards made the rule safe to apply literally, and both came from reading the rows rather than the rule: "cancelled" in the snapshot is two different events (a webhook cancellation vs. a deletion sweep over QA bookings and duplicates), and a cancellation followed by a new booking is a reschedule, which would otherwise score one lead as a no-show plus a call. Same session, second lesson: a number only means what its collection path can see. "Unread in GHL" was computed correctly in #210 and removed a day later, because setters answer from the WhatsApp phone app and GHL never learns the message was read. Before publishing a per-person metric, ask where the people actually do the work. And a process note: a prompt stored in the database but loaded at boot is deployed by the NEXT deploy, not by the UPDATE, so write it immediately before the merge that needs it.
- **2026-09-22: a large, steady skip bucket is a rule gap, not noise ([PR #217](https://github.com/neurogrowth-cr/ng-agent/pull/217)).** Twice in August a "the mover is broken" complaint was a visibility problem and the strike_sweep rows proved the code right, so the reflex became "check the audit rows and answer with counts". Third complaint, same reflex, different answer: the rows showed `no_whatsapp: 58` on every sweep for weeks. That bucket was named after the assumption baked into the filter (WhatsApp is the only channel), and every Messenger lead, every GHL email, and every logged call fell into it. An audit trail confirms what the code did; it cannot tell you the code is asking the right question. When a skip reason is a constant fraction of every run, open a few of those cards and read them as a setter would. Second lesson from the same fix: a pure decision function is only as good as the data reaching it. Emails sent through Max never touched GHL at all, so no rule change could count them; the fix had to widen the input (a table read merged into the message history), not the rule.

- **2026-10-04: a half-finished change to a live intake path is worse than either end state, and our watchdogs cannot see it.** A session split IG/Messenger intake across two GHL workflows: it narrowed the published one, then stopped before the replacement (a draft copy) was set up. For about 21 hours organic Instagram leads got no card and no Slack post, and nothing alerted: the workflow drift check only knows "unpublished or gone", and the booking divergence check only watches bookings. **Patterns:** (1) when moving traffic from path A to path B, build and publish B first, confirm one real event went through B, and only then narrow A; never leave a session with A narrowed and B in draft. (2) A copied workflow inherits the guard that the change added to the original: the copy still carried the "Social DM contact? / has phone or email" branch that existed to drop exactly the contacts the copy was meant to serve. Read every branch of a duplicated flow against the population it will now see. (3) The cheapest detector for this class is per-channel volume: organic IG lead posts went from about 10 a day to zero overnight. A per-source "no leads in N hours where the trailing week averaged M" check would have caught it the same evening; not built yet.
- **2026-10-04: at our lead volumes, "zero leads for N hours" is not a usable rule; model the silence instead.** Building the per-channel watchdog (#254), every uniform-rate rule either missed the 2026-10-03 Instagram gap or fired on ordinary quiet nights: volume is low (WhatsApp about 2 a day, the form 2 to 25 a day) and bursty (12 Messenger contacts in 25 minutes from one sync). **Patterns:** (1) count distinct active hours, not posts, so a burst is one piece of evidence; (2) let silence accrue only in waking hours, which makes "never fires on a quiet night" structural instead of tuned; (3) rate a young channel over its own age, not a fixed week, or a channel connected yesterday looks dead-quiet by definition; (4) backtest on a real month, list every fire with a verdict, and pick the threshold at the knee (here 5: 4 doubles alerts, 6 loses the incident). Also: a public repo cannot carry production lead rows as fixtures; keep the real backtest local and give the test synthetic fixtures shaped like the incident.

- **2026-10-11: a `.slice(0, n)` on text that reaches the model is a latent 400.** The Friday Delivery Wrap-Up failed 3 of 3 attempts on 2026-09-25 with `The request body is not valid JSON: no low surrogate in string`. An emoji is two UTF-16 code units, and one of the ~250 character-count cuts in index.js landed between them; JSON.stringify emits the lone half as `\ud83d` and the API rejects the body. The retry loop could not help: the same bad character went out three times. **Patterns:** (1) when a request-shaped error names a position in the body, the fault is in what we built, not in the API, and retries are wasted. (2) Fix at the boundary, not only at the sites: one sanitizer on the client covers every call site, including the ones nobody will grep next year, the same way the cron watchdog wraps every cron. (3) The cheapest proof that a string is safe for the wire is `encodeURIComponent` (throws on a lone surrogate) plus a JSON round-trip; the new test uses both. (4) Prefer `clipText` over `.slice(0, n)` for anything that ends up in a prompt, or in a DB column that is read back into one.

- **2026-10-11: a claim written before the work is only safe if it expires ([PR #330](https://github.com/neurogrowth-cr/ng-agent/pull/330)).** The boot run-once jobs claimed their token first so a crash loop could never repeat them. That guards one failure (run twice) by creating another (run never): the first of two back-to-back deploys claimed, was SIGTERM'd five seconds later, and the second read "claimed" as "done". **Patterns:** (1) "started" and "done" are different facts; a marker that cannot tell them apart will be read as whichever one is convenient for the code that reads it (same shape as the #208 warning stamp). (2) Any started-but-not-done state needs a time after which it is presumed dead, or the first interrupted run locks the job forever. (3) On Railway, every env-var upsert is a deploy, and two in a row means two boots a second apart; set run-once vars in one batch and read the job's own log line before calling it done (see the 2026-10-11 memory on run-once token burn).
- **2026-10-23: every new GHL pipeline or form is a new intake leak until the intake workflow excludes it.** "New Lead Intake and Assignment" enrols EVERY new contact; its exclusion list is hand-maintained (client calendars since 2026-08-25, webinar since 2026-10-23). The webinar funnel shipped 2026-10-21 with its own pipeline and form, nobody touched the intake workflow, and 30 registrants became claimable sales leads with duplicate Appointment Setting opportunities inside 24h. **Pattern:** when a new GHL pipeline, form or calendar appears (the pipelines list is the cheapest tell), ask in the same session whether its contacts should reach the sales intake, add the exclusion to the workflow first, then the Max-side guard, and check `lead_posts.source` the next morning. A Max-only guard still leaves the duplicate opportunity in GHL.

## 2026-10-26: the `major-change` label must be on the PR before CI reads it
- `gh pr create --label major-change` applies the label after the `opened` event is emitted, so the revert detector ran with `LABELS` empty and failed (#380). `gh run rerun` replays the same event payload, still without the label. Fix: close and reopen the PR (the `reopened` event carries the label), or push a commit after labelling. Zero-cost next time: create the PR, add the label, then push the branch's last commit.

## 2026-10-26: a refusal is data, not a lesson (#386)
- On 2026-10-24 Max refused a GHL delete and the report-feedback loop, triggered only because he was mentioned in a thread he rooted, saved a fabricated "lesson" and made him promise a behaviour change that a templated card can never apply. Prompt lessons cannot change templated output and do not record missing capabilities. Capability gaps now go to `max_backlog`, a ledger a human works monthly; lessons stay for prompt-shaped mistakes only.

## 2026-11-03: a departing seat's duties are assigned per duty, never inherited by the successor (#422)
- My summary of what still pointed at Josué proposed moving the whole `tech_ops` role to Gerald, and the plan of record had already put the launch go/no-go on him as ops lead. Ron split it three ways: Phase 1 is Valeria's, Phase 2 is Gerald's, QA is Ron's. **Pattern:** when someone leaves, list each duty the role carries in code and ask who owns that duty; a role constant is a bundle of unrelated duties. Route a duty by the role that owns the work, so the next change of seat does not move it.

## 2026-11-03: anything that must fire at a fixed hour belongs on Railway, not in a Claude scheduled task on the Mac
- Brainstorming Ron's Clarity Brief (spec PR #416), the first recommendation was a Claude scheduled task on this Mac because it reaches connectors with zero code. Ron asked what time the Mac had to be on. The honest answer killed the idea: the `scheduled-tasks` runner fires only while the Mac is awake with the app open, and that same day the daily 09:09 task ran at 17:35. **Pattern:** a Mac-side scheduled task is for one-off checks and anything whose lateness costs nothing; a recipe with a deadline (a morning brief, a digest, a watchdog) goes to Max on Railway or another always-on runner, even when that means a PR per source. Say the Mac dependency out loud in the first proposal instead of listing it as a footnote.

## 2026-11-08: check the stated root cause against the code before fixing it (dash #432)
- The incident brief said the dash sequence sync set `customer_id` only on insert. The code recomputed the owner on every run; the real gap was the catch-up runs skipping once a sync had saved that day. Fixing the stated cause would have changed nothing. **Pattern:** read the code path a brief blames before building on it, and say so in the summary when the brief was wrong.

## 2026-11-08: SQL applied by hand to production is a migration owed the same day
- Two triggers and three functions went into the portal database as plain SQL during the incident. Until dash #432 the schema history did not match production, and the only copy of the SQL was a patch file nobody could find a day later. **Pattern:** after a hand-applied fix, read the live definitions back (`pg_get_functiondef`, `pg_get_triggerdef`), commit them as an idempotent migration (`create or replace`, `drop trigger if exists`), and record it in the migration history.

## 2026-11-08: a "runs once a day, skip if already done" job turns late data into a next-day bug
- The sequence sync was correct on every run, but its catch-up runs stopped when the day's sync had saved, so anything the team saved after 06:30 waited until tomorrow. **Pattern:** when a job joins two things people enter at different times (a campaign in Prosp, a handler in the portal), the job must rerun after either side changes, or the write itself must do the join (a trigger). A daily skip is only safe when the inputs cannot change during the day.

## 2026-12-18: a booking link goes out only after the prospect's yes to booking it (Ron, conversation-owner pilot)
- Step 0's second pass reported "sends the calendar when asked" as a pass. Ron corrected it: Max first says the next step is a short call and asks whether he may send the calendar link, and the link goes out only after the prospect answers yes in the conversation. Interest, or a yes to "a call", does not release it. **Pattern:** a rule about what an agent may send is a code gate on the thread (`calendarGate()`), not a prompt line. With the prompt line alone the model put the link in a first draft with no yes in the thread 27 times in one run of 462 turns and 6 times in the next; the gate caught every one.
- The gate itself was wrong twice before it was right. Looking for our question by its question mark missed real ones. Accepting any mention of a link matched the word inside a document URL, and 3 links went out on "ok te aviso". **Pattern:** test a gate on the real negatives, not only on the cases it should open for: list every turn where it opened and read them. Where the agent's own earlier step can be recorded (`calendar_asked_at`), use that state as the key and keep the pattern for the chats a person started.

## 2026-12-18: a fit gate is a business dial, so it sits behind a switch and Ron sets it
- After the first replay closed 8 of the 26 leads who really booked, the rule was written as "borderline goes to the phone, a clear no-fit is closed". Ron wanted the opposite of a filter: the calendar has room, so anyone with a business who shows interest goes to the call. **Pattern:** how strict to be with leads depends on how full the calendar is, which the code cannot know. Put it behind a switch (`GUARDIAN_OWNER_FIT=open|strict`), state both readings with their cost, and let Ron choose before tuning to either.

## 2026-12-18: when a ruling changes a rule, every text the model reads has to change, not only the prompt
- The owner prompt said price is not a filter, and in the first run of the third replay pass Max still repeated the 1,500 dollar floor to 5 prospects and told 10 that this is meant for those who sell to companies: the FAQ passed alongside the prompt kept its old "Calificación" section. **Pattern:** after a ruling, search every text fed to the model (FAQ, voice samples, examples) for the old rule, and add a structural check for the old sentence so a leftover shows up as a count.

## 2026-12-18: a second agent that writes to prospects starts from the voice rules already approved for the first
- The owner prompt was written with its own voice rules. Ron asked for Kai's casual mode and Kai's paragraphs, which already existed as code in ng-automation (`lib/writing-style.js`). **Pattern:** before writing voice rules for a new prospect-facing agent, read the approved ones and port the code that enforces them (lowercase opening, capital after a sentence end, paragraph split), then say in the summary which artifact was taken as the source when the user names it loosely.

## 2026-12-18: say what the agent read, not only what the test could not see
- The step 0 summary said the replay "judges single turns against the real history". Ron read it as Max not reading the whole conversation. Max did get the full chat up to each turn; the limit was that his own earlier replies are never in a real thread. **Pattern:** state a test's limit as two plain sentences, what the agent was given and what was missing, and write the behaviour itself as a rule (the whole conversation is read before every message) so it is not left to inference.

## 2026-12-19: a rule in lib/ is dead if the caller's select does not carry the field it reads
- The never-by-email rule for auto replies (2026-12-03) lived in `autoReplyWaitMs()` as `row.channel === 'email'`, with a passing unit test. The only production caller read open cards with a `.select()` that did not list `channel`, so the field was always undefined and the rule never fired; one email reply went out alone five days later. **Pattern:** when a pure rule reads a new field of a row, add the field to every `.select()` that feeds it in the same PR, and add a test on the source of that select. A unit test of the rule alone proves nothing about production.

## 2026-12-19: before asking for a new key or service, grep for the one already in the repo
- The pilot spec said voice notes needed "the OpenAI key" with Ron's go, and I repeated it to him as an open approval. Max already had `transcribeAudio()` on Whisper, and the service already boots with that key. **Pattern:** before listing a paid key or a new service as something to approve, search the repo and the env variable names for it.

## 2026-12-20: a function and a variable name do not prove a service works
- I told Ron that Max "already has Whisper" and that voice notes needed no new key, because `transcribeAudio()` and `OPENAI_API_KEY` were in the code. OpenAI rejects that key: the last real Slack voice note (2026-11-26) had failed with 401, and the local copy fails too. He approved the build on a claim nobody had checked. **Pattern:** before saying an integration works, find its last real successful call (`agent_activity`, a log line, a row it writes) or make one harmless call. "The code exists", "the variable is set" and "it works" are three different checks: say which one was made.

## 2026-12-20: a Railway variable change is a restart; look at what is running first
- With Ron's go I set `OPENAI_API_KEY` on ng-pm-MAX at 20:07 CR. I had checked the clock (Sunday evening, no 09:30 backlog run) but not what Max was doing: #668 had merged nine minutes earlier and its one-time VoC catch-up was in its second pass. The restart cut it. 32 calls were stored and the claim stayed `started`. The next boot that came 15 minutes after the claim (the #672 docs merge) retried it and finished: 36 calls, claim `done`. Nothing was lost, thanks to the retry rule of #330 and not to my care.
- **Pattern:** before any restart of Max, a variable upsert as much as a merge, look at three things: (1) how old the running deployment is and which commit it runs, (2) its boot log for a run-once line ("extracting now", "run-once"), (3) `agent_knowledge` for a claim at `started|` with no `done|`. If something is in flight, wait for its `done|` or its end row. The time of day alone is not enough: other sessions merge and arm one-time jobs at any hour.

## 2026-12-23: a rule Ron loosened for one scope is not a rule he deleted everywhere

- **What happened.** Ron's ruling of 2026-12-18 loosened the fit gate of the conversation owner pilot. Writing the new guardian FAQ on 2026-12-20 I carried that to every guardian reply and proposed deleting "Solo B2B califica" and the 1,500 dollar floor. On 2026-12-23 Ron kept the floor and gave its number ("1k +"), and stated the B2C fit as a fact to write down, not a line to drop.
- **Pattern:** when a ruling loosens a rule for one scope (a pilot, a segment), do not extend it to another scope by deleting the rule there. Show the line and ask for the new value: keep, lower to X, or drop. When his answer changes one line, re-check the lines I had rewritten around my own version (here the close line, written for a text with no floor).
- **Also:** a draft that fails validation in the live check can mean the text contradicts itself. The first corrected text kept the floor and still told Max to invite people under it; in the check Max closed that lead anyway, twice, against the rule. Run the final text through the real models before it goes to production, every time the text changes, not only the first time.

## 2026-12-24: a checker that is not given the rule fails in both directions

- **What happened.** The guardian's second read was never given the qualifying rules. The visible symptom was that it doubted every honest close. Testing the fix against the old prompt showed the other half: without the rules it also passed wrong closes, 3 of 3, to a lead who charges 700 dollars and to a lead who charges in colones.
- **Pattern:** when a second model call judges an output against a business rule, give it the rule from the same source the writer reads (here the FAQ in force), never a copy in code. Test both directions on every wording change: the cases that must pass and the cases that must be stopped. A fix tuned only on "should pass" cases loosens the check.
- **Also:** a reviewer that has to compare numbers gets it wrong unless it is told to write both numbers down first (it placed 550 "between 600 and 1,000"). And an unreadable reviewer answer can be a cut answer: print `stop_reason` before blaming the parser (`max_tokens` 500 was too small once the prompt made it reason).
