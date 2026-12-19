// Rules test for the Instagram DM ad referral (lib/igAdReferral.js).
// Run:  node test/ig-ad-referral.test.js
const crypto = require('crypto');
const ig = require('../lib/igAdReferral');

let failures = 0;
const check = (name, got, want) => {
  const ok = JSON.stringify(got) === JSON.stringify(want);
  if (!ok) failures++;
  console.log(`${ok ? 'ok  ' : 'FAIL'} ${name}${ok ? '' : ` got ${JSON.stringify(got)} want ${JSON.stringify(want)}`}`);
};

const SECRET = 'test-secret';
const body = JSON.stringify({ object: 'instagram', entry: [] });
const sig = `sha256=${crypto.createHmac('sha256', SECRET).update(body).digest('hex')}`;
check('1a a body signed with the app secret passes', ig.validSignature(body, sig, SECRET), true);
check('1b a changed body fails', ig.validSignature(`${body} `, sig, SECRET), false);
check('1c a wrong secret fails', ig.validSignature(body, sig, 'other'), false);
check('1d no header fails', ig.validSignature(body, undefined, SECRET), false);
check('1e no secret configured fails', ig.validSignature(body, sig, ''), false);
check('1f a malformed header fails without throwing', ig.validSignature(body, 'sha256=zz', SECRET), false);

const q = (s) => new URLSearchParams(s);
check('2a the handshake echoes the challenge', ig.verifyChallenge(q('hub.mode=subscribe&hub.verify_token=tok&hub.challenge=123'), 'tok'), '123');
check('2b a wrong token gets nothing', ig.verifyChallenge(q('hub.mode=subscribe&hub.verify_token=no&hub.challenge=123'), 'tok'), null);
check('2c no token configured gets nothing', ig.verifyChallenge(q('hub.mode=subscribe&hub.verify_token=&hub.challenge=123'), ''), null);

const referral = { ref: 'x', ad_id: '23860717759420796', source: 'ADS', type: 'OPEN_THREAD', ads_context_data: { ad_title: 'Lo que pasa | cuando\nfunciona', photo_url: 'https://x/y.jpg' } };
const payload = {
  object: 'instagram',
  entry: [{ id: '178', time: 1, messaging: [
    { sender: { id: '1453626486838846' }, recipient: { id: '178' }, timestamp: 1797000000000, message: { mid: 'm1', text: 'Hola, quiero info', referral } },
    { sender: { id: '999' }, recipient: { id: '178' }, timestamp: 1797000001000, message: { mid: 'm2', text: 'sin anuncio' } },
    { sender: { id: '178' }, recipient: { id: '1453626486838846' }, timestamp: 1797000002000, message: { mid: 'm3', is_echo: true, text: 'respuesta', referral } },
    { sender: { id: '555' }, recipient: { id: '178' }, timestamp: 1797000003000, message: { mid: 'm4', referral: { source: 'SHORTLINK', type: 'OPEN_THREAD', ref: 'abc' } } },
  ] }],
};
const got = ig.extractAdReferrals(payload);
check('3a only the DM that answers an ad is kept', got.length, 1);
check('3b who, which ad, when', [got[0].igUserId, got[0].adId, got[0].at], ['1453626486838846', '23860717759420796', '2026-12-11T14:40:00.000Z']);
check('3c the ad title is cleaned for storage', got[0].adTitle, 'Lo que pasa   cuando funciona');
check('3d the message text is never carried', JSON.stringify(got).includes('quiero info'), false);
check('3e a payload that is not Instagram gives nothing', ig.extractAdReferrals({ object: 'page', entry: payload.entry }), []);
check('3f an empty or broken payload gives nothing', [ig.extractAdReferrals(null), ig.extractAdReferrals({ object: 'instagram' })], [[], []]);

check('4a the storage key is the Instagram user id', ig.knowledgeKey('1453626486838846'), 'ig-ad:1453626486838846');
const v = ig.knowledgeValue(got[0], '2026-12-18T00:00:00.000Z');
check('4b the value round-trips', ig.parseKnowledgeValue(v), { adId: '23860717759420796', at: '2026-12-11T14:40:00.000Z', adTitle: 'Lo que pasa   cuando funciona' });
check('4c a value without an ad id parses to nothing', ig.parseKnowledgeValue('abc|x'), null);

if (failures) { console.error(`\n${failures} failing`); process.exit(1); }
console.log('\nAll ig-ad-referral tests passed.');
