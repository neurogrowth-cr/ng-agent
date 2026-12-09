// Sales Navigator seat watch: seat states and the post contracts (recipe §4).
//   Run:  node test/sales-nav-seats.test.js
//
// What has to hold, because each one is a silent failure if it regresses:
//   • a person's LATEST row decides their state (the sheet only grows, so an
//     old "Expired" row must never alert once a newer row exists);
//   • a seat lasts 27 days from activation (Ron, 2026-12-09);
//   • a renewal row nobody activated is an action, with its link in the DM
//     and never in the channel;
//   • an inactive dash client is never an action;
//   • a person with no dash match still alerts;
//   • a quiet day sends no DM;
//   • a sheet with no dated row, or without the header, is a broken read;
//   • no 'undefined', 'null', 'NaN' or em dash ever reaches Slack.
const S = require('../lib/salesNavSeats');

let failures = 0;
function check(label, ok, detail = '') {
  if (!ok) { failures++; console.error(`FAIL ${label}${detail ? `\n  ${detail}` : ''}`); }
  else console.log(`ok   ${label}`);
}

const now = new Date('2026-12-09T14:10:00Z'); // Wednesday 08:10 CR
const today = S.crSerial(now);
const HEADER = ['N', 'Name', 'LinkedIn URL', 'Primary Email', 'Activation Link', 'Status', 'Date created', 'Activation Date', 'Payment'];
const LINK = 'https://www.linkedin.com/enterprise-authentication/activate?activationIdentifier=null_undefined_NaN';
const row = (n, name, slug, { link = LINK, status = 'Active', created = null, activated = null } = {}) =>
  [n, name, slug ? `linkedin.com/in/${slug}` : 'NA', '', link, status, created === null ? '' : today + created, activated === null ? '' : today + activated, ''];

const sheet = [
  HEADER,
  [4, 'Roberto Requenes', 'NA'], // placeholder row, not a seat
  row(1, 'Esteban', 'esteban', { status: 'Expired', created: -62, activated: -60 }),
  row(2, 'Old Renewed', 'renewed', { status: 'Expired', created: -40, activated: -40 }),
  row(3, 'James', 'james', { created: -29, activated: -29 }), // ended 2 days ago, no new row
  row(5, 'Kathy', 'kathy', { status: 'Expired', created: -33, activated: -33 }),
  row(6, 'Esteban', 'esteban', { created: -26, activated: -26 }), // ends tomorrow
  row(7, 'Old Renewed', 'renewed', { created: -3, activated: -1 }), // 26 days left
  row(8, 'Kathy A.', 'kathy', { status: '', created: -6 }), // link ready, never activated
  row(9, 'Gone Client', 'gone', { created: -29, activated: -29 }), // inactive in the dash
  row(10, 'Gone Live', 'gonelive', { created: -10, activated: -10 }), // inactive, seat still running
  row(11, 'Nobody Knows', 'unknown-person', { created: -30, activated: -30 }), // no dash match
  row(12, 'Emmis', 'emmis', { link: '', status: 'New' }), // no link, no dates: stale
  row(13, 'Cosiba', 'cosiba', { status: 'New', created: -42 }), // link from 42 days ago: stale
  row(14, 'Ends Today', 'endstoday', { created: -27, activated: -27 }),
  row(15, 'Edge Six', 'edgesix', { created: -21, activated: -21 }), // 6 days left: ok
  row(16, 'Edge Five', 'edgefive', { created: -22, activated: -22 }), // 5 days left: request
];
const clients = [
  { client_name: 'Selva Design - Esteban Ossenbach', is_active: true, linkedin_handlers: 'https://www.linkedin.com/in/Esteban/' },
  { client_name: 'Renewed Co', is_active: true, linkedin_handler: 'linkedin.com/in/renewed' },
  { client_name: 'Buena Vista Solutions', is_active: true, linkedin_handlers: '["https://linkedin.com/in/james?x=1"]' },
  { client_name: 'Kathy Arguedas - DIY', is_active: true, linkedin_handlers: 'https://www.linkedin.com/in/kathy' },
  { client_name: 'Gone Client SA', is_active: false, linkedin_handlers: 'https://www.linkedin.com/in/gone' },
  { client_name: 'Gone Live SA', is_active: false, linkedin_handlers: 'https://www.linkedin.com/in/gonelive' },
  { client_name: 'Emmis Capital', is_active: true, linkedin_handlers: 'https://www.linkedin.com/in/emmis' },
  { client_name: 'Cosiba Inversiones', is_active: true, linkedin_handlers: 'https://www.linkedin.com/in/cosiba' },
  { client_name: 'Ends Today SA', is_active: true, linkedin_handlers: 'https://www.linkedin.com/in/endstoday' },
  { client_name: 'Edge Six SA', is_active: true, linkedin_handlers: 'https://www.linkedin.com/in/edgesix' },
  { client_name: 'Edge Five SA', is_active: true, linkedin_handlers: 'https://www.linkedin.com/in/edgefive' },
  // a retired duplicate card with the same profile must not win over the active one
  { client_name: 'Selva (retired card)', is_active: false, linkedin_handlers: 'https://www.linkedin.com/in/esteban' },
];

const lines = S.parseSeatRows(sheet, today, 'tab');
const sum = S.summarizeSeats({ lines, clientRows: clients, now });
const names = (list) => list.map((p) => p.name);
const find = (n) => sum.people.find((p) => p.name === n);

check('placeholder row is not a seat', lines.every((l) => l.name !== 'Roberto Requenes'));
check('one person per profile', sum.totals.people === 12, `people ${sum.totals.people}`);
check('seat length is 27 days', S.SEAT_DAYS === 27);
check('latest row wins: renewed person is ok', find('RENEWED CO').state === 'ok' && find('RENEWED CO').left === 26);
check('27 days from activation: ends tomorrow', find('SELVA DESIGN - ESTEBAN OSSENBACH').state === 'request' && find('SELVA DESIGN - ESTEBAN OSSENBACH').left === 1);
check('active duplicate card wins the name', !sum.people.some((p) => p.name.includes('RETIRED')));
check('ended 2 days ago with no new row is expired', find('BUENA VISTA SOLUTIONS').state === 'expired' && find('BUENA VISTA SOLUTIONS').ago === 2);
check('ends today is a request, not expired', find('ENDS TODAY SA').state === 'request' && find('ENDS TODAY SA').left === 0);
check('5 days left is a request', find('EDGE FIVE SA').state === 'request');
check('6 days left is ok', find('EDGE SIX SA').state === 'ok');
check('unactivated renewal row is activate, with the prior end', find('KATHY ARGUEDAS - DIY').state === 'activate' && find('KATHY ARGUEDAS - DIY').priorEnd === today - 6);
check('expired list', JSON.stringify(names(sum.expired)) === JSON.stringify(['NOBODY KNOWS', 'BUENA VISTA SOLUTIONS']), names(sum.expired).join(','));
check('unmatched person still alerts', sum.expired.some((p) => p.name === 'NOBODY KNOWS' && !p.matched));
check('inactive client is never an action', !['expired', 'activate', 'request', 'review'].some((k) => sum[k].some((p) => p.name.startsWith('GONE'))));
check('inactive client with a running seat is listed apart', names(sum.inactiveLive).join() === 'GONE LIVE SA');
check('stale actions leave the daily lists', names(sum.stale).sort().join() === 'COSIBA INVERSIONES,EMMIS CAPITAL', names(sum.stale).join(','));
check('totals add up', sum.totals.ok + sum.totals.actions + sum.totals.stale + sum.totals.inactiveLive + sum.totals.inactiveDone === sum.totals.people);

const dm = S.formatSeatDm(sum);
const board = S.formatSeatBoard(sum);
check('DM passes its contract', S.checkSeatPost(dm, sum, 'dm').length === 0, S.checkSeatPost(dm, sum, 'dm').join('; '));
check('board passes its contract', S.checkSeatPost(board, sum, 'board').length === 0, S.checkSeatPost(board, sum, 'board').join('; '));
check('DM carries the activation link', dm.includes(`<${LINK}|abrir link>`));
check('board never carries an activation link', !board.includes('abrir link') && !board.includes('activationIdentifier'));
check('DM leaves stale and ok seats out', !dm.includes('COSIBA') && !dm.includes('RENEWED CO') && !dm.includes('GONE'));
check('board lists stale and inactive-live seats', board.includes('COSIBA INVERSIONES') && board.includes('GONE LIVE SA') && !board.includes('GONE CLIENT SA'));
check('unmatched person is labelled', dm.includes('NOBODY KNOWS (sin cliente en el dash)'));
check('no em dash', !/—/.test(dm + board));
console.log(`\n${dm}\n\n${board}\n`);

// The contract must be able to fail.
check('contract catches a dropped line', S.checkSeatPost(dm.replace(/^• BUENA VISTA.*\n/m, ''), sum, 'dm').length > 0);
check('contract catches undefined', S.checkSeatPost(dm.replace('ayer', 'undefined'), sum, 'dm').length > 0 || S.checkSeatPost(dm.replace('mañana', 'undefined'), sum, 'dm').length > 0);
check('contract catches a link in the board', S.checkSeatPost(`${board}\n<${LINK}|abrir link>`, sum, 'board').length > 0);
check('contract catches a wrong header', S.checkSeatPost(dm.replace('PENDIENTES', 'COSAS'), sum, 'dm').length > 0);

// A quiet day sends no DM, and the board still posts.
const quiet = S.summarizeSeats({ lines: S.parseSeatRows([HEADER, row(1, 'A', 'renewed', { created: -3, activated: -3 })], today), clientRows: clients, now });
check('quiet day: no DM', S.formatSeatDm(quiet) === null);
check('quiet day: board says nothing to do', S.formatSeatBoard(quiet).includes('Nada que pedir ni activar hoy.') && S.checkSeatPost(S.formatSeatBoard(quiet), quiet, 'board').length === 0);

// Broken reads.
check('no header row: not the license tab', S.parseSeatRows([['a', 'b'], [1, 2]], today) === null);
check('zero rows is a broken read', S.checkSeatRead(S.summarizeSeats({ lines: [], clientRows: [], now })).length > 0);
const undated = S.summarizeSeats({ lines: S.parseSeatRows([HEADER, row(1, 'A', 'a', { created: -3 })], today), clientRows: [], now });
check('no dated row is a broken read', S.checkSeatRead(undated).length > 0);
check('a good read passes', S.checkSeatRead(sum).length === 0);

// Dates: real serials, typed text, and garbage.
check('serial date', S.parseSheetDate(46303, today).serial === 46303);
check('"8 Oct" takes the nearest year', S.parseSheetDate('8 Oct', today).serial === 46303);
check('"10 Nov 26"', S.parseSheetDate('10 Nov 26', today).serial === 46336);
check('"3 dic 2026" in Spanish', S.parseSheetDate('3 dic 2026', today).serial === 46359);
check('blank is empty', S.parseSheetDate('', today).empty === true && S.parseSheetDate(null, today).empty === true);
check('garbage is bad, not empty', S.parseSheetDate('pronto', today).bad === true && S.parseSheetDate('31 Feb 26', today).bad === true);
const badRow = [HEADER, [1, 'Bad Date', 'linkedin.com/in/renewed', '', LINK, 'Active', today - 3, 'pronto', '']];
const bad = S.summarizeSeats({ lines: S.parseSeatRows(badRow, today), clientRows: clients, now });
check('unreadable date goes to review, never silent', bad.review.length === 1 && S.formatSeatDm(bad).includes('fecha ilegible en la fila 2'));

// Profile matching.
check('slug: accents and encoding', S.linkedinSlug('https://www.linkedin.com/in/Laura-Morales-Ure%C3%B1a/?x') === 'laura-morales-ureña');
check('slug: leading newline', S.linkedinSlug('\r\nlinkedin.com/in/carlos') === 'carlos');
check('slug: NA is none', S.linkedinSlug('NA') === null);
check('today is the Costa Rica day', S.crSerial(new Date('2026-12-10T05:30:00Z')) === today);
check('SQL skips the demo client', /is_demo/.test(S.SQL.clients));

if (failures) { console.error(`\n${failures} failure(s)`); process.exit(1); }
console.log('\nall good');
