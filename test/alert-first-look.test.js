// Alert first look, part 3: vendor alert emails.  Run:  node test/alert-first-look.test.js
//
// lib/alertFirstLook.js is pure (no Slack, no Gmail, no model), so it is required
// directly. Recipe ~/automations/ops/recipes/alert-first-look.md section 4a:
// this file is the machine check for the verdict contract. Fixture emails are
// hand-written to the shape each vendor sends; card numbers and tokens in them
// are fake and exist to prove they never reach Slack.
const afl = require('../lib/alertFirstLook');

let failures = 0;
function check(label, actual, expected) {
  const ok = JSON.stringify(actual) === JSON.stringify(expected);
  if (!ok) { failures++; console.error(`FAIL ${label}\n  expected: ${JSON.stringify(expected)}\n  actual:   ${JSON.stringify(actual)}`); }
  else console.log(`ok   ${label}`);
}

const MAKE_ERROR = {
  id: 'm1', mailbox: 'ronny.duarte@neurogrowth.io', mailboxLabel: "Ron's inbox", messageId: '<abc123@make.com>',
  from: 'Make <no-reply@make.com>', date: '2026-12-05T15:12:00Z',
  subject: 'Scenario "[PROD] GHL Appt Booked" encountered an error',
  body: 'The scenario [PROD] GHL Appt Booked (5148796) encountered an error in module 8 (HighLevel: Search Contacts).\nError: 429 Too Many Requests\nThe run was stored as an incomplete execution.',
};
const VERCEL_PREVIEW = {
  id: 'v1', mailbox: 'ronny.duarte@neurogrowth.io', mailboxLabel: "Ron's inbox", messageId: '<pv1@vercel.com>',
  from: 'Vercel <notifications@vercel.com>', date: '2026-12-05T16:00:00Z',
  subject: 'Failed preview deployment on team NeuroGrowth',
  body: 'The preview deployment for dash.neurogrowth.io on branch feat/inbox-rows failed.\nError: Type error in src/app/page.tsx\nWhen it works, you can promote it to production.',
};
const VERCEL_PRODUCTION = {
  id: 'v2', mailbox: 'contact@neurogrowthconsulting.com', mailboxLabel: 'contact@', messageId: '<pr1@vercel.com>',
  from: 'Vercel <notifications@vercel.com>', date: '2026-12-05T16:30:00Z',
  subject: 'Failed production deployment on team NeuroGrowth',
  body: 'The production deployment for dash.neurogrowth.io (main) failed.\nError: Command "npm run build" exited with 1',
};
const STRIPE_FAILED = {
  id: 's1', mailbox: 'contact@neurogrowthconsulting.com', mailboxLabel: 'contact@', messageId: '<st1@stripe.com>',
  from: 'Stripe <notifications@stripe.com>', date: '2026-12-05T17:00:00Z',
  subject: 'A payment of $97.00 failed',
  body: 'A payment from Acme Corp for $97.00 failed. The card 4242 4242 4242 4242 was declined (insufficient_funds). Stripe will retry automatically in 3 days. Key sk_live_51Hfakefakefake0000.',
};
const NEWSLETTER = {
  id: 'n1', mailbox: 'ronny.duarte@neurogrowth.io', mailboxLabel: "Ron's inbox", messageId: '<nl1@supabase.com>',
  from: 'Supabase <hello@supabase.com>', date: '2026-12-04T12:00:00Z',
  subject: "Supabase Launch Week 15: what's new",
  body: 'Day 1: new disk limits, usage dashboards and more.',
};
const RECEIPT = {
  id: 'r1', mailbox: 'contact@neurogrowthconsulting.com', mailboxLabel: 'contact@', messageId: '<rc1@railway.app>',
  from: 'Railway <billing@railway.app>', date: '2026-12-01T12:00:00Z',
  subject: 'Your receipt from Railway Corporation #2291-1104',
  body: 'Amount paid $20.00. Usage this month: 41 GB.',
};

// ── 1. Sender whitelist: domain or subdomain, never a lookalike.
check('1a  make.com is Make', (afl.vendorOf(MAKE_ERROR.from) || {}).id, 'make');
check('1b  a subdomain counts', (afl.vendorOf('Vercel <bounce@mail.vercel.com>') || {}).id, 'vercel');
check('1c  a lookalike domain does not', afl.vendorOf('x <alerts@notvercel.com>'), null);
check('1d  vercel.com.evil.io does not', afl.vendorOf('x <alerts@vercel.com.evil.io>'), null);
check('1e  the display name is ignored', afl.vendorOf('"Stripe" <billing@paypal.com>'), null);
check('1f  every vendor is in the Gmail query', afl.VENDORS.every((v) => v.domains.every((d) => afl.gmailQuery(0).includes(`from:${d}`))), true);
check('1g  the query never reads sent or trash', /-in:sent/.test(afl.gmailQuery(0)) && /-in:trash/.test(afl.gmailQuery(0)), true);

// ── 2. The filter (plain code): alerts kept, newsletters and receipts dropped.
const c = (e) => afl.classifyEmail(e);
check('2a  Make scenario error is kept', [c(MAKE_ERROR).keep, c(MAKE_ERROR).shape], [true, 'make_scenario_error']);
check('2b  Vercel preview failure is kept, env preview', [c(VERCEL_PREVIEW).keep, c(VERCEL_PREVIEW).shape, c(VERCEL_PREVIEW).env], [true, 'vercel_deploy_failed', 'preview']);
check('2c  Vercel production failure is kept, env production', [c(VERCEL_PRODUCTION).keep, c(VERCEL_PRODUCTION).env], [true, 'production']);
check('2d  Stripe failed payment is kept', [c(STRIPE_FAILED).keep, c(STRIPE_FAILED).shape], [true, 'stripe_customer_payment_failed']);
check('2e  a newsletter is dropped', [c(NEWSLETTER).keep, c(NEWSLETTER).reason], [false, 'newsletter_receipt_or_summary']);
check('2f  a receipt is dropped', [c(RECEIPT).keep, c(RECEIPT).reason], [false, 'newsletter_receipt_or_summary']);
check('2g  a weekly usage summary is dropped', c({ from: 'Vercel <x@vercel.com>', subject: 'Your weekly usage summary' }).keep, false);
check('2h  a declined card beats the invoice drop rule', [c({ from: 'Railway <billing@railway.app>', subject: 'Invoice payment failed: card declined' }).keep, c({ from: 'Railway <billing@railway.app>', subject: 'Invoice payment failed: card declined' }).shape], [true, 'payment_failed']);
check('2i  a vendor email with no alert shape is dropped and named', c({ from: 'Clerk <team@clerk.com>', subject: 'Meet the new Clerk dashboard' }).reason, 'no_alert_shape');
check('2j  a GitHub PR thread is not an alert, even if its title says failed', c({ from: 'Ron <notifications@github.com>', subject: '[neurogrowth-cr/ng-agent] fix(guardian): a failed send is not our answer (PR #584)' }).keep, false);
check('2k  a GitHub Actions run failure is an alert', c({ from: 'GitHub <notifications@github.com>', subject: '[neurogrowth-cr/ng-agent] Run failed: CI - main (2704c8b)' }).shape, 'github_run_failed');
check('2l  a run failure on main is production', c({ from: 'GitHub <notifications@github.com>', subject: '[neurogrowth-cr/ng-agent] Run failed: CI - main (2704c8b)' }).env, 'production');
check('2m  a non-vendor is not looked at', c({ from: 'Prospect <ceo@acme.com>', subject: 'Deployment failed?' }).reason, 'not_a_vendor');

// ── 3. Preview and production deploy failures come out differently.
check('3a  production allows only needs_you', c(VERCEL_PRODUCTION).allowed, ['needs_you']);
check('3b  preview never asks Ron', c(VERCEL_PREVIEW).allowed, ['false_alarm', 'watch']);
check('3c  a preview footer saying "production" does not flip it', afl.deployEnv(VERCEL_PREVIEW), 'preview');
check('3d  the verdict tool offers only the allowed verdicts', afl.verdictTool(c(VERCEL_PREVIEW).allowed).input_schema.properties.verdict.enum, ['false_alarm', 'watch']);

// ── 4. The verdict contract, validateFirstLook().
const good = {
  make: { verdict: 'watch', reason: 'One rate-limit error that Make stored for retry.', evidence: ['Error: 429 Too Many Requests'] },
  preview: { verdict: 'false_alarm', reason: 'A preview build on a feature branch; nothing customer facing changed.', evidence: ['"The preview deployment for dash.neurogrowth.io on branch feat/inbox-rows failed."'] },
  production: { verdict: 'needs_you', reason: 'The live dashboard did not get the new build.', evidence: ['Command "npm run build" exited with 1'], next_step: 'Open the failed production deployment in Vercel and read its build log.' },
  stripe: { verdict: 'watch', reason: 'Stripe retries the charge by itself in three days.', evidence: ['Stripe will retry automatically in 3 days.'] },
};
const v = (verdict, email) => afl.validateFirstLook(verdict, email, c(email));
check('4a  Make verdict passes', v(good.make, MAKE_ERROR).ok, true);
check('4b  preview verdict passes (quotes stripped)', v(good.preview, VERCEL_PREVIEW).ok, true);
check('4c  production verdict passes', v(good.production, VERCEL_PRODUCTION).ok, true);
check('4d  Stripe verdict passes', v(good.stripe, STRIPE_FAILED).ok, true);
check('4e  needs_you on a preview failure fails', v({ ...good.production, evidence: ['Error: Type error in src/app/page.tsx'] }, VERCEL_PREVIEW).ok, false);
check('4f  false_alarm on a production failure fails', v({ ...good.preview, evidence: ['Command "npm run build" exited with 1'] }, VERCEL_PRODUCTION).ok, false);
check('4g  a verdict outside the whitelist fails', v({ ...good.make, verdict: 'cleared' }, MAKE_ERROR).problems[0], 'verdict "cleared" is not one of false_alarm, watch, needs_you');
check('4h  no evidence fails', v({ ...good.make, evidence: [] }, MAKE_ERROR).problems, ['no evidence line']);
check('4i  blank evidence lines count as none', v({ ...good.make, evidence: ['  ', ''] }, MAKE_ERROR).problems, ['no evidence line']);
check('4j  evidence not quoted from the email fails', v({ ...good.make, evidence: ['The scenario had some trouble'] }, MAKE_ERROR).problems, ['no evidence line is a verbatim quote of the email']);
check('4k  "fixed" in the reason fails', v({ ...good.make, reason: 'Make fixed it on retry.' }, MAKE_ERROR).problems, ['reason says "fixed"; Max gives verdicts only']);
check('4l  "restarted" in the next step fails', v({ ...good.production, next_step: 'I restarted the build.' }, VERCEL_PRODUCTION).ok, false);
check('4m  "resolved" and "paused" are caught too', [v({ ...good.make, reason: 'Resolved.' }, MAKE_ERROR).ok, v({ ...good.make, reason: 'I paused the scenario.' }, MAKE_ERROR).ok], [false, false]);
const SUPA_PAUSED = { from: 'Supabase <noreply@supabase.com>', subject: 'Your project ng-portal has been paused', body: 'Your project ng-portal has been paused due to inactivity.' };
check('4n  the vendor\'s own word "paused", quoted, is allowed', afl.validateFirstLook({ verdict: 'needs_you', reason: 'The project is off.', evidence: ['Your project ng-portal has been paused due to inactivity.'], next_step: 'Restore it from the Supabase dashboard.' }, SUPA_PAUSED, c(SUPA_PAUSED)).ok, true);
check('4o  needs_you without a next step fails', v({ ...good.production, next_step: '' }, VERCEL_PRODUCTION).problems, ['needs_you without a next step']);
check('4p  no reason fails', v({ ...good.make, reason: ' ' }, MAKE_ERROR).problems, ['no reason']);
check('4q  no verdict object fails', afl.validateFirstLook(null, MAKE_ERROR, c(MAKE_ERROR)).ok, false);

// ── 5. One fixture broken on purpose: the contract must go red on it, with
// every problem named. If this ever passes, the check is not checking.
const BROKEN = { verdict: 'all_good', reason: 'I fixed the deploy and resolved it.', evidence: [] };
const broken = v(BROKEN, VERCEL_PRODUCTION);
check('5a  the broken fixture is red', broken.ok, false);
check('5b  it names every problem', broken.problems, [
  'verdict "all_good" is not one of false_alarm, watch, needs_you',
  'no evidence line',
  'reason says "fixed"; Max gives verdicts only',
]);

// ── 6. What reaches Slack: no card number, no key, no body, no mention.
const stripeItem = { email: STRIPE_FAILED, cls: c(STRIPE_FAILED), verdict: { ...good.stripe, evidence: ['The card 4242 4242 4242 4242 was declined (insufficient_funds).', 'Key sk_live_51Hfakefakefake0000.'] } };
const line = afl.formatVerdictLine(stripeItem);
check('6a  the card number never reaches Slack', /4242 4242/.test(line), false);
check('6b  the key never reaches Slack', /sk_live/.test(afl.safeLine('Key sk_live_51Hfakefakefake0000.')), false);
check('6c  the body is not in the line', line.includes('Acme Corp for $97.00'), false);
check('6d  one line', line.includes('\n'), false);
check('6e  the line names verdict, vendor and subject', /^\*Watch\* · Stripe · "A payment of \$97.00 failed"/.test(line), true);
check('6f  a URL loses its query string', afl.safeLine('see https://vercel.com/x/deploy?token=abc123 now'), 'see https://vercel.com/x/deploy now');
check('6g  no Slack mention survives', afl.safeLine('<!channel> <@U123>').includes('<'), false);
const prodLine = afl.formatVerdictLine({ email: VERCEL_PRODUCTION, cls: c(VERCEL_PRODUCTION), verdict: good.production });
check('6h  needs_you carries its next step', / Next: Open the failed production deployment/.test(prodLine), true);

// ── 7. The run DM: nothing when there is nothing; labelled dry run otherwise.
check('7a  no verdicts, no failures, no DM', afl.formatRunDm({ items: [], dropped: [{ vendor: 'supabase', subject: 'x', reason: 'r' }] }), null);
const dm = afl.formatRunDm({
  items: [stripeItem, { email: VERCEL_PRODUCTION, cls: c(VERCEL_PRODUCTION), verdict: good.production }],
  failed: [{ vendorName: 'Make', subject: 'Scenario failed', problems: ['no evidence line'] }],
  unreadable: [{ label: 'contact@', error: 'invalid_grant' }],
});
check('7b  the DM is labelled dry run', dm.startsWith('[DRY RUN] Alert first look: 2 vendor alerts looked at.'), true);
check('7c  needs_you is listed first', dm.split('\n')[1].startsWith('• *Needs you* · Vercel'), true);
check('7d  a contract failure says no verdict', /\*No verdict\* · Make/.test(dm), true);
check('7e  an unreadable inbox says could not check, never green', /\*Could not check\* contact@: invalid_grant/.test(dm), true);
check('7f  live DM has no dry-run label', afl.formatRunDm({ failed: [{ vendorName: 'Make', subject: 's', problems: ['p'] }], dry: false }).startsWith('Alert first look:'), true);

// ── 8. Dedupe and the daily divergence check.
const rows = [
  { action: 'vendor_verdict', created_at: '2026-12-05T15:20:00Z', output: { key: afl.emailKey(MAKE_ERROR), vendor: 'make', shape: 'make_scenario_error' } },
  { action: 'vendor_contract_failed', created_at: '2026-12-05T16:10:00Z', output: { key: afl.emailKey(VERCEL_PREVIEW) } },
  { action: 'vendor_verdict', created_at: '2026-11-20T15:20:00Z', output: { key: 'mid:old', vendor: 'make', shape: 'make_scenario_error' } },
];
check('8a  the key is the Message-ID, shared by both inboxes', afl.emailKey({ ...MAKE_ERROR, mailbox: 'other', id: 'zz' }), afl.emailKey(MAKE_ERROR));
check('8b  no Message-ID falls back to mailbox and id', afl.emailKey({ id: 'q9', mailbox: 'contact@x' }), 'gmail:contact@x:q9');
check('8c  verdicted and failed emails are both done', [...afl.verdictedKeys(rows)].sort(), [afl.emailKey(MAKE_ERROR), 'mid:old', afl.emailKey(VERCEL_PREVIEW)].sort());
check('8d  seen this week counts the same vendor and shape, 7 days', afl.seenThisWeek(rows, c(MAKE_ERROR), new Date('2026-12-05T18:00:00Z')), 1);
const d = afl.divergence([MAKE_ERROR, VERCEL_PREVIEW, VERCEL_PRODUCTION, STRIPE_FAILED], rows);
check('8e  divergence finds the two without a verdict', [d.matched, d.withVerdict, d.contractFailed.length, d.missing.map((e) => e.id)], [4, 1, 1, ['v2', 's1']]);
check('8f  two missing is red', d.level, 'red');
check('8g  nothing missing is green', afl.divergence([MAKE_ERROR], rows).level, 'green');
// 2026-12-08T01:40Z is Monday Dec 7, 19:40 CR.
check('8h  Monday looks back over the weekend', [afl.divergenceWindowHours(new Date('2026-12-08T01:40:00Z')), afl.divergenceWindowHours(new Date('2026-12-09T01:40:00Z'))], [73, 25]);

// ── 9. Switches and Gmail bodies.
check('9a  default mode is dry_run', afl.mode({}), 'dry_run');
check('9b  only "live" is live', [afl.mode({ ALERT_FIRST_LOOK_MODE: 'live' }), afl.mode({ ALERT_FIRST_LOOK_MODE: 'LIVE ' }), afl.mode({ ALERT_FIRST_LOOK_MODE: 'yes' })], ['live', 'live', 'dry_run']);
check('9c  disabled only on "true"', [afl.disabled({}), afl.disabled({ ALERT_FIRST_LOOK_DISABLED: 'true' }), afl.disabled({ ALERT_FIRST_LOOK_DISABLED: '1' })], [false, true, false]);
const b64 = (s) => Buffer.from(s).toString('base64').replace(/\+/g, '-').replace(/\//g, '_');
check('9d  nested text/plain is found', afl.extractText({ mimeType: 'multipart/mixed', parts: [{ mimeType: 'multipart/alternative', parts: [{ mimeType: 'text/plain', body: { data: b64('Deploy failed.') } }, { mimeType: 'text/html', body: { data: b64('<p>x</p>') } }] }] }), 'Deploy failed.');
check('9e  HTML only is stripped to text', afl.extractText({ mimeType: 'text/html', body: { data: b64('<style>p{}</style><p>Build&nbsp;failed</p>') } }), 'Build failed');
check('9f  nothing falls back to the snippet', afl.extractText({ mimeType: 'multipart/mixed', parts: [] }, 'snip'), 'snip');
check('9g  the prompt carries the allowed verdicts and the reprompt reason', (() => {
  const p = afl.buildPrompt(VERCEL_PREVIEW, c(VERCEL_PREVIEW), { seen: 1, problems: ['no evidence line'] });
  return [/Verdicts allowed for this shape: false_alarm, watch/.test(p), /failed the contract: no evidence line/.test(p)];
})(), [true, true]);
check('9h  the system rules forbid replying and claiming a fix', /never suggest replying to the vendor/.test(afl.SYSTEM_APPEND) && /Never say you fixed/.test(afl.SYSTEM_APPEND), true);

// ── 11. Real subjects seen in Ron's inbox (August to December 2026), names
// of clients replaced. The filter must keep every alert and drop the rest.
const REAL = [
  ['noreply@us2.make.com', 'Encountered error in Prosp Lead Replies and comment replies scenario', 'make_scenario_error'],
  ['noreply@us2.make.com', 'Encountered 5 errors in Prosp Lead Replies and comment replies scenario', 'make_scenario_error'],
  ['noreply@us2.make.com', 'The scenario Meta Ads Performance Sync has been stopped.', 'make_scenario_error'],
  ['notifications@vercel.com', 'Preview deployment failed for dash-neurogrowth-io', 'vercel_deploy_failed'],
  ['notifications@vercel.com', '[Action Required] Payment Failed for the Supabase Integration', 'payment_failed'],
  ['notifications@vercel.com', 'Increased On-Demand Usage for Neurogrowth Consulting\'s projects', 'vercel_usage'],
  ['notifications@vercel.com', 'Neurogrowth Consulting\'s projects has used $15 of $20 in monthly Pro plan credit', 'vercel_usage'],
  ['notifications@vercel.com', '[Action Required] Node.js 20 is being discontinued on October 1st, 2026', 'vercel_usage'],
  ['failed-payments@stripe.com', '$57.00 payment to Fathom Video Inc. was unsuccessful again', 'stripe_our_payment_failed'],
  ['invoice@stripe.com', 'Your receipt from Neurogrowth Consulting LLC #2828-4452', null],
  ['invoice@make.com', 'Your receipt from Celonis Inc. #2066-4817', null],
  ['notifications@stripe.com', 'Payment of $140.00 from A Client for B&R-LinkedIn Flywheel-LATAM', null],
  ['notifications@stripe.com', 'Your $319.18 payout for B&R-LinkedIn Flywheel-LATAM is on the way', null],
  ['notifications@stripe.com', 'New payment methods coming to Link starting December 10, 2026', null],
  ['upcoming-invoice@stripe.com', 'Your iClosed subscription will renew soon', null],
  ['notifications@vercel.com', 'Weekly Usage Summary for Neurogrowth Consulting\'s projects', null],
  ['notifications@vercel.com', 'Upcoming change to Standard build billing for your team', null],
  ['ship@info.vercel.com', 'eve 1.0 is now generally available', null],
  ['welcome@supabase.com', 'Supa Update November 2026', null],
  ['welcome@supabase.com', 'Welcome to Supabase', null],
  ['emily@clerk.com', 'Clerk is heading to Vegas. Plus, new tools for your agent.', null],
  ['info@make.com', '81% never get past the AI pilot. Are you one of them?', null],
  ['info@make.com', '[Webinar] Feed CRM signals back to LinkedIn, plus a chance at ad credits', null],
];
const realMiss = REAL.filter(([f, s, shape]) => (c({ from: `x <${f}>`, subject: s }).shape || null) !== shape).map(([, s]) => s);
check('11a every real alert is kept with its shape, every real non-alert dropped', realMiss, []);
check('11b our own card failing on a vendor is needs_you only', c({ from: 'x <failed-payments@stripe.com>', subject: '$57.00 payment to Fathom Video Inc. was unsuccessful' }).allowed, ['needs_you']);

// ── 10. The real index.js block, end to end, against fake Gmail, Supabase,
// Slack and model. Extracted from index.js rather than copied (index.js boots
// the Slack app on require), the same way test/cron-liveness.test.js does.
const fs = require('fs');
const path = require('path');
const SRC = fs.readFileSync(path.join(__dirname, '..', 'index.js'), 'utf8');
const start = SRC.indexOf('// ─── ALERT FIRST LOOK: VENDOR EMAILS');
const end = SRC.indexOf('// ─── END ALERT FIRST LOOK', start);
const BLOCK = SRC.slice(start, end);
check('10a the block is found in index.js', start > 0 && end > start, true);
check('10b the block only reads Gmail (no modify, trash, send, labels)', /messages\.(modify|batchModify|batchDelete|delete|trash|untrash|send|insert|import)\b|users\.(labels|drafts|threads)\b/.test(BLOCK), false);
check('10c both crons are declared for the liveness audit', /runAlertFirstLook:\s+'10 7-19 \* \* 1-5'/.test(SRC) && /runAlertFirstLookDivergence:\s+'40 19 \* \* 1-5'/.test(SRC), true);
check('10d the hourly cron is registered with that expression', /cron\.schedule\('10 7-19 \* \* 1-5', wrapCronJob\('runAlertFirstLook'/.test(BLOCK), true);

function harness({ inboxes, answers, mode = 'dry_run', rowsError = null }) {
  const rows = [], posts = [], prompts = [];
  const mkGmail = (account) => ({ users: { messages: {
    list: async ({ q }) => {
      const box = inboxes[account];
      if (box instanceof Error) throw box;
      if (!/from:vercel\.com/.test(q)) throw new Error('query is not the vendor query');
      return { data: { messages: box.map((e) => ({ id: e.id })) } };
    },
    get: async ({ id, format }) => {
      const e = inboxes[account].find((x) => x.id === id);
      const headers = [{ name: 'From', value: e.from }, { name: 'Subject', value: e.subject }, { name: 'Message-ID', value: e.messageId }];
      const payload = format === 'full' ? { mimeType: 'text/plain', headers, body: { data: Buffer.from(e.body).toString('base64') } } : { headers };
      return { data: { id, internalDate: String(Date.parse(e.date)), labelIds: ['INBOX'], payload, snippet: '' } };
    },
  } } });
  const stubs = {
    require: (m) => require(m.replace('./lib/', '../lib/')),
    google: { gmail: ({ auth }) => mkGmail(auth) },
    getGoogleAuth: () => 'ron',
    clarityContactGoogleAuth: () => 'contact',
    CLARITY_RON_EMAIL: 'ron@x', CLARITY_CONTACT_EMAIL: 'contact@x',
    MAKE_API_TOKEN: null, RON_SLACK_ID: 'URON',
    agentEvents: { crDay: (d) => new Date(d).toISOString().slice(0, 10) },
    logActivity: (r) => rows.push({ ...r, created_at: new Date().toISOString() }),
    portalSupabase: { from: () => {
      const q = { _actions: null,
        select() { return q; }, eq() { return q; }, in(_c, a) { q._actions = a; return q; }, gte() { return q; }, order() { return q; },
        limit: async () => rowsError ? { data: null, error: { message: rowsError } } : { data: rows.filter((r) => q._actions.includes(r.action)), error: null } };
      return q;
    } },
    callClaude: async (msgs, _r, _u, _c, opts) => {
      prompts.push({ text: msgs[0].content, tool: opts.finalTool, only: opts.onlyTools });
      const subject = /Subject: (.*)/.exec(msgs[0].content)[1];
      const list = answers[subject];
      return { structured: list.shift() };
    },
    slack: { client: { chat: { postMessage: async (m) => { posts.push(m); return { ok: true }; } } } },
    cron: { schedule: () => {} },
    wrapCronJob: (_n, fn) => fn,
    console: { log() {}, warn() {}, error() {} },
  };
  const names = Object.keys(stubs);
  const fn = new Function(...names, `${BLOCK}\nreturn { runAlertFirstLook, runAlertFirstLookDivergence };`);
  const real = fn(...names.map((n) => stubs[n]));
  // The lib reads the switches from the real process.env at call time.
  const withMode = (f) => async (c) => {
    const prev = process.env.ALERT_FIRST_LOOK_MODE;
    process.env.ALERT_FIRST_LOOK_MODE = mode;
    try { return await f(c); } finally { if (prev === undefined) delete process.env.ALERT_FIRST_LOOK_MODE; else process.env.ALERT_FIRST_LOOK_MODE = prev; }
  };
  return { runAlertFirstLook: withMode(real.runAlertFirstLook), runAlertFirstLookDivergence: withMode(real.runAlertFirstLookDivergence), rows, posts, prompts };
}
const recent = (e, minsAgo) => ({ ...e, date: new Date(Date.now() - minsAgo * 60e3).toISOString() });

(async () => {
  // Dry run: verdicts for the four alerts, one DM, newsletter and receipt dropped.
  const inboxes = {
    ron: [recent(MAKE_ERROR, 300), recent(VERCEL_PREVIEW, 240), recent(NEWSLETTER, 200)],
    contact: [recent(VERCEL_PRODUCTION, 180), recent(STRIPE_FAILED, 120), recent(RECEIPT, 100), recent({ ...MAKE_ERROR, id: 'm1-copy' }, 300)],
  };
  const answers = {
    [MAKE_ERROR.subject]: [good.make],
    [VERCEL_PREVIEW.subject]: [good.preview],
    [VERCEL_PRODUCTION.subject]: [good.production],
    [STRIPE_FAILED.subject]: [{ ...good.stripe, reason: 'Stripe fixed it.' }, good.stripe],   // first answer breaks the contract
  };
  const h = harness({ inboxes, answers });
  await h.runAlertFirstLook('corr-1');
  const verdictRows = h.rows.filter((r) => r.action === 'vendor_verdict');
  check('10e one verdict per alert email, the copy in contact@ is the same email', verdictRows.map((r) => r.output.verdict).sort(), ['false_alarm', 'needs_you', 'watch', 'watch']);
  check('10f one DM to Ron, labelled dry run, nothing in the channel', [h.posts.length, h.posts[0].channel, h.posts[0].text.startsWith('[DRY RUN]')], [1, 'URON', true]);
  check('10g a failed first answer is reprompted once with the reason', h.prompts.filter((p) => /failed the contract: reason says "fixed"/.test(p.text)).length, 1);
  check('10h the preview prompt offers no needs_you', h.prompts.find((p) => /Failed preview/.test(p.text)).tool.input_schema.properties.verdict.enum, ['false_alarm', 'watch']);
  check('10i no tools but the verdict tool outside Make', h.prompts.every((p) => Array.isArray(p.only) && p.only.length === 0), true);
  check('10j the log never holds a body or a card number', JSON.stringify(h.rows).match(/4242 4242|Acme Corp for|sk_live/g), null);
  check('10k the DM lists what the rule dropped', /Dropped by rule this run \(2\)/.test(h.posts[0].text), true);
  // Restart safe: a second run reads the verdicts back and says nothing.
  const before = h.prompts.length;
  await h.runAlertFirstLook('corr-2');
  check('10l the next run gives no second verdict and sends nothing', [h.prompts.length - before, h.posts.length], [0, 1]);

  // Live: one line per alert in #ng-infra-alerts; a verdict that fails twice
  // reaches Ron by DM and nothing about it is posted.
  const live = harness({
    inboxes: { ron: [recent(VERCEL_PRODUCTION, 90), recent(MAKE_ERROR, 80)], contact: [] },
    answers: { [VERCEL_PRODUCTION.subject]: [good.production], [MAKE_ERROR.subject]: [{ verdict: 'watch', reason: 'ok', evidence: [] }, { verdict: 'watch', reason: 'I restarted it', evidence: ['made up'] }] },
    mode: 'live',
  });
  await live.runAlertFirstLook('corr-3');
  const chan = live.posts.filter((p) => p.channel === 'C0CJHURB9MW');
  const dms = live.posts.filter((p) => p.channel === 'URON');
  check('10m live posts one line per good verdict to #ng-infra-alerts', [chan.length, chan[0].text.startsWith('*Needs you* · Vercel'), chan[0].text.includes('\n')], [1, true, false]);
  check('10n the double contract failure goes to Ron only', [dms.length, /\*No verdict\* · Make/.test(dms[0].text), /DRY RUN/.test(dms[0].text)], [1, true, false]);
  check('10o the failure is recorded so it is not retried every hour', live.rows.filter((r) => r.action === 'vendor_contract_failed').length, 1);

  // An inbox that cannot be read: "could not check", and the run is not green.
  const dead = harness({ inboxes: { ron: [recent(MAKE_ERROR, 60)], contact: new Error('invalid_grant') }, answers: { [MAKE_ERROR.subject]: [good.make] } });
  let threw = null;
  try { await dead.runAlertFirstLook('corr-4'); } catch (e) { threw = e.message; }
  check('10p an unreadable inbox makes the run an error', /could not check contact@: invalid_grant/.test(threw || ''), true);
  check('10q and Ron reads "could not check" next to the verdicts', /\*Could not check\* contact@: invalid_grant/.test(dead.posts[0].text), true);
  threw = null;
  try { await dead.runAlertFirstLook('corr-5'); } catch (e) { threw = e.message; }
  check('10r a dead inbox DMs once a day, but every run stays an error', [dead.posts.length, Boolean(threw)], [1, true]);

  // Dedupe state unreadable: nothing runs, the run is an error.
  const blind = harness({ inboxes: { ron: [recent(MAKE_ERROR, 60)], contact: [] }, answers: {}, rowsError: 'timeout' });
  threw = null;
  try { await blind.runAlertFirstLook('corr-6'); } catch (e) { threw = e.message; }
  check('10s no dedupe state, no verdicts', [Boolean(threw), blind.prompts.length, blind.posts.length], [true, 0, 0]);

  // Daily divergence: an alert email with no verdict DMs Ron; all covered is silent.
  const div = harness({ inboxes: { ron: [recent(VERCEL_PRODUCTION, 120), recent(NEWSLETTER, 120)], contact: [] }, answers: {} });
  await div.runAlertFirstLookDivergence('corr-7');
  check('10t a gap DMs Ron with the subject', [div.posts.length, /1 of 1 vendor alert email since the last check got no verdict/.test(div.posts[0].text), /Failed production deployment/.test(div.posts[0].text)], [1, true, true]);
  const ok = harness({ inboxes: { ron: [recent(VERCEL_PRODUCTION, 120)], contact: [] }, answers: { [VERCEL_PRODUCTION.subject]: [good.production] } });
  await ok.runAlertFirstLook('corr-8');
  const sent = ok.posts.length;
  await ok.runAlertFirstLookDivergence('corr-9');
  check('10u no gap, no DM, a green row', [ok.posts.length - sent, ok.rows.find((r) => r.action === 'vendor_divergence').status], [0, 'green']);
  const divDead = harness({ inboxes: { ron: [], contact: new Error('invalid_grant') }, answers: {} });
  threw = null;
  try { await divDead.runAlertFirstLookDivergence('corr-10'); } catch (e) { threw = e.message; }
  check('10v divergence with an unreadable inbox says could not check, never green', [Boolean(threw), /could not check/.test(divDead.posts[0].text), divDead.rows[0].status], [true, true, 'could_not_check']);

  if (failures) { console.error(`\n${failures} failure(s)`); process.exit(1); }
  console.log('\nall alert-first-look checks passed');
})().catch((e) => { console.error('FAIL harness threw:', e); process.exit(1); });
