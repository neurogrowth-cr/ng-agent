// Rules test for prospect WhatsApp replies (dash call reminders → #ng-sales-goats).
// Run:  node test/prospect-whatsapp-reply.test.js
const pw = require('../lib/prospectWhatsappReply');

let failures = 0;
function check(label, actual, expected) {
  const ok = JSON.stringify(actual) === JSON.stringify(expected);
  if (!ok) { failures++; console.error(`FAIL ${label}\n  expected: ${JSON.stringify(expected)}\n  actual:   ${JSON.stringify(actual)}`); }
  else console.log(`ok   ${label}`);
}

const BODY = {
  id: 'wa:wamid.HBgLNTA2ODg4ODc3NzcVAgASGBQzQUY=',
  prospectName: 'Ana Rojas',
  callTime: 'miércoles, 16 de diciembre, 3:00 p. m. (hora de Costa Rica)',
  setterId: 'Wdjte1temxfR0lpi5RGV',
  closerId: null,
  ghlContactId: 'abcDEF1234567890',
  phoneLast4: '7777',
  phone: '+50688887777',
  text: '  No   puedo a esa hora ',
  stopRequested: false,
  mode: 'live',
};

// ── 1. Payload checks (fail closed)
check('1a  a reply is accepted', pw.checkReply(BODY).ok, true);
check('1b  text is one line', pw.checkReply(BODY).reply.text, 'No puedo a esa hora');
check('1c  an id that is not a WhatsApp id is refused', pw.checkReply({ ...BODY, id: 'help:42' }).ok, false);
check('1d  empty text is refused', pw.checkReply({ ...BODY, text: '  ' }).ok, false);
check('1e  an unknown mode is refused', pw.checkReply({ ...BODY, mode: 'loud' }).ok, false);
check('1f  a full phone number is refused', pw.checkReply({ ...BODY, phoneLast4: '50688887777' }).ok, false);
check('1g  a contact id with symbols is refused', pw.checkReply({ ...BODY, ghlContactId: 'x/../y' }).ok, false);
check('1h  a missing prospect and call are fine', pw.checkReply({ ...BODY, prospectName: null, callTime: null, ghlContactId: null }).ok, true);
check('1i  a non object is refused', pw.checkReply('x').ok, false);
check('1j  long text is clipped to 500', pw.checkReply({ ...BODY, text: 'a'.repeat(900) }).reply.text.length, 500);

// ── 2. Who is tagged
const map = (id) => ({ wdjte1temxfr0lpi5rgv: 'U0BFA4SRVQC' })[String(id).toLowerCase()] || null;
const reply = pw.checkReply(BODY).reply;
check('2a  the setter is tagged', pw.mentionFor(reply, map), 'U0BFA4SRVQC');
check('2b  falls back to the closer', pw.mentionFor({ ...reply, setterId: 'unknown', closerId: 'Wdjte1temxfR0lpi5RGV' }, map), 'U0BFA4SRVQC');
check('2c  nobody when nothing maps', pw.mentionFor({ ...reply, setterId: 'x', closerId: null }, map), null);

// ── 3. The post
const text = pw.formatReply(reply, { locationId: 'LOC123', mention: 'U0BFA4SRVQC' });
check('3a  names the prospect, shows the full number as a WhatsApp link, tags the setter', text.split('\n')[0], '💬 *Ana Rojas* respondió al WhatsApp de recordatorios (<https://wa.me/50688887777|+50688887777>) <@U0BFA4SRVQC>');
check('3k  without the full number, the last 4 digits', pw.formatReply({ ...reply, phone: null }, {}).split('\n')[0], '💬 *Ana Rojas* respondió al WhatsApp de recordatorios (número terminado en 7777)');
check('1k  a phone that is not E.164 is refused', pw.checkReply({ ...BODY, phone: '8888 7777' }).ok, false);
check('3b  shows the call time', text.includes('Llamada: miércoles, 16 de diciembre, 3:00 p. m. (hora de Costa Rica)'), true);
check('3c  quotes the message', text.includes('> No puedo a esa hora'), true);
check('3d  links the GHL contact', text.includes('<https://app.gohighlevel.com/v2/location/LOC123/contacts/detail/abcDEF1234567890|Ver contacto en GHL>'), true);
check('3e  no stop line when not asked', text.includes('🛑'), false);
check('3f  a stop request says so', pw.formatReply({ ...reply, stopRequested: true }, {}).includes('🛑 Pidió no recibir más recordatorios'), true);
check('3g  Slack control characters are escaped', pw.formatReply({ ...reply, text: '<!channel> & co' }, {}).includes('> &lt;!channel&gt; &amp; co'), true);
check('3h  no link without a contact', pw.formatReply({ ...reply, ghlContactId: null }, { locationId: 'LOC123' }).includes('Ver contacto'), false);
check('3i  an unknown prospect reads plainly', pw.formatReply({ ...reply, prospectName: null }, {}).startsWith('💬 Un prospecto respondió'), true);
check('3j  no em dashes', /—/.test(text), false);

if (failures) { console.error(`\n${failures} failure(s)`); process.exit(1); }
console.log('\nall prospect WhatsApp reply checks passed');
