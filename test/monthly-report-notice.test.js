// Rules test for the monthly client report notice (dash → Slack).
// Run:  node test/monthly-report-notice.test.js
const mr = require('../lib/monthlyReportNotice');

let failures = 0;
function check(label, actual, expected) {
  const ok = JSON.stringify(actual) === JSON.stringify(expected);
  if (!ok) { failures++; console.error(`FAIL ${label}\n  expected: ${JSON.stringify(expected)}\n  actual:   ${JSON.stringify(actual)}`); }
  else console.log(`ok   ${label}`);
}

const READY = {
  id: '167d1381-9e00-489b-9146-e580b18e5cc4',
  clientName: 'Consultora Ejemplo',
  periodStart: '2026-11-09',
  periodEnd: '2026-12-09',
  status: 'draft',
  note: null,
  adminUrl: 'https://dash.neurogrowth.io/admin/campaign-health?section=reports',
};

// ── 1. Payload checks (fail closed)
check('1a  a ready report is accepted', mr.checkNotice(READY).ok, true);
check('1b  a report that needs a look is accepted', mr.checkNotice({ ...READY, status: 'needs_attention', note: 'validation: 3 finding(s)' }).ok, true);
check('1c  an approved report is refused', mr.checkNotice({ ...READY, status: 'approved' }).ok, false);
check('1d  an id that is not a report id is refused', mr.checkNotice({ ...READY, id: 'help:42' }).ok, false);
check('1e  a missing client is refused', mr.checkNotice({ ...READY, clientName: ' ' }).ok, false);
check('1f  a date in another shape is refused', mr.checkNotice({ ...READY, periodEnd: '09/12/2026' }).ok, false);
check('1g  a link outside the dash admin is refused', mr.checkNotice({ ...READY, adminUrl: 'https://evil.example/admin' }).ok, false);
check('1h  a non object is refused', mr.checkNotice('x').ok, false);

// ── 2. Text
const notice = mr.checkNotice(READY).notice;
check(
  '2a  a ready report tags the reviewers and links to the screen',
  mr.formatNotice(notice, { mentions: ['U0BAAC0KS82', 'U09Q3BXJ18B'] }),
  [
    '<@U0BAAC0KS82> <@U09Q3BXJ18B> 📄 Monthly report ready to review: *Consultora Ejemplo*',
    'Period: 2026-11-09 to 2026-12-09',
    '<https://dash.neurogrowth.io/admin/campaign-health?section=reports|Open Monthly reports> · Read both PDFs, then approve and send, regenerate with a note, or skip.',
  ].join('\n')
);
check('2b  a dry run tags nobody', mr.formatNotice(notice).startsWith('📄 Monthly report'), true);
const flagged = mr.checkNotice({ ...READY, status: 'needs_attention', note: 'validation: 3 finding(s)' }).notice;
check('2c  findings are said in plain words', mr.formatNotice(flagged).includes('⚠️ Needs a look: the automatic check found 3 things to read before approving.'), true);
check('2d  one finding is singular', mr.reasonText('validation: 1 finding(s)'), 'the automatic check found 1 thing to read before approving');
check('2e  a month with no outreach says what to do', mr.reasonText('no_activity_in_period').includes('check the campaign in Prosp first'), true);
check('2f  a failed diagnosis says what to do', mr.reasonText('diagnosis_failed: timeout').includes('Regenerate with a note'), true);
check('2g  the client name cannot inject Slack markup', mr.formatNotice(mr.checkNotice({ ...READY, clientName: 'Acme <!channel> & Co' }).notice).includes('*Acme &lt;!channel&gt; &amp; Co*'), true);
check('2h  an unknown note is escaped, not dropped', mr.reasonText('<b>x</b>'), '&lt;b&gt;x&lt;/b&gt;');

// ── 2b. When it sends itself
const timed = mr.checkNotice({ ...READY, autoSendAt: '2026-12-11T12:23:00.000Z' }).notice;
check('2i  a clean report says when it goes out, in Costa Rica time', mr.formatNotice(timed).includes('⏱️ It goes to the client by itself on Dec 11, 6:23 AM (Costa Rica).'), true);
check('2j  and that anyone can stop it', mr.formatNotice(timed).includes('Until then anyone in fulfillment can send it now, regenerate it with a note, or skip it.'), true);
check('2k  a flagged report never carries a send time', mr.checkNotice({ ...READY, status: 'needs_attention', note: 'validation: 1 finding(s)', autoSendAt: '2026-12-11T12:23:00.000Z' }).notice.autoSendAt, null);
check('2l  a flagged report says it waits for a person', mr.formatNotice(flagged).includes('This one does not send by itself.'), true);
check('2m  a send time that is not a date is ignored', mr.checkNotice({ ...READY, autoSendAt: 'soon' }).notice.autoSendAt, null);

// ── 3. Reviewers
check('3a  the default reviewers are Gerald and Valeria', mr.reviewersFrom(''), ['U0BAAC0KS82', 'U09Q3BXJ18B']);
check('3b  an env list replaces them', mr.reviewersFrom('U05HXGX18H3'), ['U05HXGX18H3']);
check('3c  a malformed env list falls back to the default', mr.reviewersFrom('gerald, valeria'), ['U0BAAC0KS82', 'U09Q3BXJ18B']);

if (failures) { console.error(`\n${failures} failure(s)`); process.exit(1); }
console.log('\nall monthly report notice checks passed');
