// Rules test for voice notes read as text.  Run:  node test/voice-notes.test.js
//
// lib/voiceNotes.js is pure (no network, no OpenAI), so it is required directly.
// Messages have the GHL v2 conversation-message shape; every name, address and
// sentence is made up (public repo). The audio/video detection was also checked
// against real files on 2026-12-20 (46 of 46 agreed with ffprobe); those files
// are lead data and stay out of the repo.
const vn = require('../lib/voiceNotes');
const pg = require('../lib/pipelineGuardian');
const hr = require('../lib/hotReplies');

let failures = 0;
function check(label, actual, expected) {
  const ok = JSON.stringify(actual) === JSON.stringify(expected);
  if (!ok) { failures++; console.error(`FAIL ${label}\n  expected: ${JSON.stringify(expected)}\n  actual:   ${JSON.stringify(actual)}`); }
  else console.log(`ok   ${label}`);
}

const MIN = 60e3, H = 60 * MIN, DAY = 24 * H;
const NOW = Date.parse('2026-12-21T16:00:00Z'); // a Monday, 10:00 CR
const at = (msAgo) => new Date(NOW - msAgo).toISOString();
const STORE = 'https://static-assets.internal.usercontent.site/loc/conv/msg';
let seq = 0;
const inMsg = (msAgo, body, over = {}) => ({ id: `m${++seq}`, direction: 'inbound', messageType: 'TYPE_WHATSAPP', body, dateAdded: at(msAgo), userId: '', ...over });
const outMsg = (msAgo, body, over = {}) => ({ id: `m${++seq}`, direction: 'outbound', messageType: 'TYPE_WHATSAPP', body, dateAdded: at(msAgo), source: 'app', userId: '', ...over });
const voice = (msAgo, file = 'nota.ogg', over = {}) => inMsg(msAgo, '', { attachments: [`${STORE}/${file}`], ...over });

// ── which message is a voice note ──
{
  const wa = voice(10 * MIN);
  const a = vn.voiceAttachment(wa);
  check('WhatsApp .ogg with no text is a candidate', [a.id, a.ext, a.sendExt, a.offHost], [wa.id, 'ogg', 'ogg', false]);
  check('Instagram .mp4 is a candidate (the file decides later)', vn.voiceAttachment(voice(10 * MIN, 'clip.mp4', { messageType: 'TYPE_INSTAGRAM' })).sendExt, 'mp4');
  check('.opus is sent to Whisper as .ogg', vn.voiceAttachment(voice(MIN, 'nota.opus')).sendExt, 'ogg');
  check('the attachment may be an object with a url', vn.voiceAttachment(inMsg(MIN, '', { attachments: [{ url: `${STORE}/nota.ogg` }] })).ext, 'ogg');
  check('a query string does not hide the extension', vn.voiceAttachment(voice(MIN, 'nota.ogg?sig=abc.def')).ext, 'ogg');
  check('an image is not a candidate', vn.voiceAttachment(voice(MIN, 'foto.jpeg')), null);
  check('a PDF is not a candidate', vn.voiceAttachment(voice(MIN, 'propuesta.pdf')), null);
  check('no extension is not a candidate', vn.voiceAttachment(inMsg(MIN, '', { attachments: ['https://lookaside.fbsbx.com/ig_messaging_cdn/?asset_id=1'] })), null);
  check('an attachment with a caption is not a voice note', vn.voiceAttachment(inMsg(MIN, 'vea esto', { attachments: [`${STORE}/nota.ogg`] })), null);
  check('two attachments are not a voice note', vn.voiceAttachment(inMsg(MIN, '', { attachments: [`${STORE}/a.ogg`, `${STORE}/b.ogg`] })), null);
  check('our own audio is not the lead speaking', vn.voiceAttachment(outMsg(MIN, '', { attachments: [`${STORE}/nota.ogg`] })), null);
  check('a message with no id cannot be cached, so it is skipped', vn.voiceAttachment({ ...voice(MIN), id: '' }), null);
  check('a file stored elsewhere is flagged, not downloaded', vn.voiceAttachment(inMsg(MIN, '', { attachments: ['https://example.test/nota.ogg'] })).offHost, true);
  check('http is never an allowed address', vn.allowedHost('http://static-assets.internal.usercontent.site/a.ogg'), false);
  check('a look-alike host is not allowed', vn.allowedHost('https://usercontent.site.example.test/a.ogg'), false);
  check('an internal address is not allowed', vn.allowedHost('https://169.254.169.254/latest/meta-data/a.ogg'), false);
  check('GoHighLevel storage is allowed', vn.allowedHost(`${STORE}/a.ogg`), true);
}

// ── what gets transcribed before the guardian decides ──
{
  const answer = outMsg(H, 'Hola, cómo le va?');
  const since = NOW - H;
  const one = [answer, voice(10 * MIN)];
  check('one waiting voice note is transcribed', vn.waitingVoiceNotes(one, { since, now: NOW }).map((n) => n.id), [one[1].id]);
  const withText = [answer, inMsg(12 * MIN, 'le mando audio'), voice(10 * MIN)];
  check('typed messages around it do not block it', vn.waitingVoiceNotes(withText, { since, now: NOW }).length, 1);
  check('a photo in the same run keeps it all with Sebastián', vn.waitingVoiceNotes([answer, voice(10 * MIN), voice(9 * MIN, 'foto.jpeg')], { since, now: NOW }), []);
  check('an empty message in the same run keeps it all with Sebastián', vn.waitingVoiceNotes([answer, voice(10 * MIN), inMsg(9 * MIN, '')], { since, now: NOW }), []);
  const five = [answer, ...[10, 9, 8, 7, 6].map((m) => voice(m * MIN))];
  check('more than four voice notes in a row stay with Sebastián', vn.waitingVoiceNotes(five, { since, now: NOW }), []);
  const four = [answer, ...[10, 9, 8, 7].map((m) => voice(m * MIN))];
  check('four are transcribed, oldest first', vn.waitingVoiceNotes(four, { since, now: NOW }).map((n) => n.id), four.slice(1).map((m) => m.id));
  check('a voice note answered already is not waiting', vn.waitingVoiceNotes([voice(2 * H), answer], { since, now: NOW }), []);
  check('one older than 14 days is left alone', vn.waitingVoiceNotes([voice(15 * DAY)], { since: 0, now: NOW }), []);
  const off = [answer, inMsg(10 * MIN, '', { attachments: ['https://example.test/nota.ogg'] })];
  check('a file on an unknown host is not downloaded', vn.waitingVoiceNotes(off, { since, now: NOW }), []);
  check('and it is counted, so the fallback is not silent', vn.offHostWaiting(off, { since }), 1);
  check('nothing to count on the usual host', vn.offHostWaiting(one, { since }), 0);
  check('no messages, no work', vn.waitingVoiceNotes([], { since: 0, now: NOW }), []);
}

// ── older voice notes for the drafter ──
{
  const thread = [voice(40 * DAY), voice(6 * DAY), voice(5 * DAY), voice(4 * DAY), voice(3 * DAY), voice(2 * DAY), outMsg(DAY, 'Perfecto')];
  const ctx = vn.contextVoiceNotes(thread, { now: NOW });
  check('the four newest, newest first, none older than 30 days', ctx.map((n) => n.id), [thread[5].id, thread[4].id, thread[3].id, thread[2].id]);
  const read = vn.applyTranscripts(thread, new Map([[thread[5].id, 'vendo seguros a empresas']]));
  check('one already read is not asked for again', vn.contextVoiceNotes(read, { now: NOW }).map((n) => n.id), [thread[4].id, thread[3].id, thread[2].id, thread[1].id]);
}

// ── sound or video, from the bytes ──
{
  const box = (type, payload = Buffer.alloc(0)) => { const b = Buffer.alloc(8 + payload.length); b.writeUInt32BE(8 + payload.length, 0); b.write(type, 4, 'latin1'); payload.copy(b, 8); return b; };
  const hdlr = (kind) => box('hdlr', Buffer.concat([Buffer.alloc(8), Buffer.from(kind, 'latin1'), Buffer.alloc(12)]));
  const mp4 = (...kinds) => Buffer.concat([box('ftyp', Buffer.from('mp42\0\0\0\0mp42isom', 'latin1')), box('moov', Buffer.concat(kinds.map(hdlr))), Buffer.alloc(32)]);
  check('Instagram voice note: one sound track', vn.fileKind(mp4('soun'), 'mp4'), 'audio');
  check('Instagram video: a picture track too', vn.fileKind(mp4('vide', 'soun'), 'mp4'), 'video');
  check('a silent video is still a video', vn.fileKind(mp4('vide'), 'mp4'), 'video');
  check('an mp4 with no track named is not guessed', vn.fileKind(mp4(), 'mp4'), 'unknown');
  check('.m4a is read the same way', vn.fileKind(mp4('soun'), 'm4a'), 'audio');
  const ogg = Buffer.concat([Buffer.from('OggS', 'latin1'), Buffer.alloc(60)]);
  check('WhatsApp voice note: an Ogg file', vn.fileKind(ogg, 'ogg'), 'audio');
  check('an error page saved as .ogg is not audio', vn.fileKind(Buffer.from('<!DOCTYPE html><html><body>Not found</body></html>'), 'ogg'), 'unknown');
  check('an error page saved as .mp4 is not audio', vn.fileKind(Buffer.from('<!DOCTYPE html><html><body>Not found</body></html>'), 'mp4'), 'unknown');
  check('an mp3 with an ID3 tag', vn.fileKind(Buffer.concat([Buffer.from('ID3', 'latin1'), Buffer.alloc(40)]), 'mp3'), 'audio');
  check('a wav file', vn.fileKind(Buffer.concat([Buffer.from('RIFF', 'latin1'), Buffer.alloc(40)]), 'wav'), 'audio');
  check('an empty download is not audio', vn.fileKind(Buffer.alloc(0), 'ogg'), 'unknown');
  check('not a buffer', vn.fileKind('OggS', 'ogg'), 'unknown');
  check('track kinds are read from every hdlr box', [...vn.mp4Tracks(mp4('soun', 'vide'))], ['soun', 'vide']);
}

// ── can the transcript stand in for the lead ──
{
  const seg = (start, end, logprob, noSpeech = 0.02) => ({ start, end, avg_logprob: logprob, no_speech_prob: noSpeech, text: '' });
  const good = { text: '  Hola, yo tengo una  consultora de recursos humanos y le vendo a empresas medianas. ', language: 'spanish', duration: 12.4, segments: [seg(0, 6, -0.21), seg(6, 12.4, -0.3)] };
  check('a clear Spanish note passes, spaces tidied', vn.transcriptVerdict(good), { ok: true, reason: null, text: 'Hola, yo tengo una consultora de recursos humanos y le vendo a empresas medianas.', seconds: 12.4 });
  check('English passes too', vn.transcriptVerdict({ ...good, language: 'english' }).ok, true);
  check('the two-letter code and capitals are the same language', [vn.transcriptVerdict({ ...good, language: 'es' }).ok, vn.transcriptVerdict({ ...good, language: 'Spanish' }).ok, vn.transcriptVerdict({ ...good, language: 'pt' }).reason], [true, true, 'language']);
  check('nothing heard', vn.transcriptVerdict({ ...good, text: '   ' }).reason, 'no_text');
  check('longer than five minutes goes to a person', vn.transcriptVerdict({ ...good, duration: 301 }).reason, 'too_long');
  check('a language we do not sell in is not trusted', vn.transcriptVerdict({ ...good, language: 'portuguese' }).reason, 'language');
  check('the subtitle line Whisper invents on silence', vn.transcriptVerdict({ ...good, text: 'Subtítulos realizados por la comunidad de Amara.org' }).reason, 'hallucination');
  check('the other one', vn.transcriptVerdict({ ...good, text: 'Gracias por ver el video.' }).reason, 'hallucination');
  const long = `Mire, yo vi el anuncio y le cuento. ${'Tenemos una firma de contabilidad con doce personas y los clientes llegan por referidos. '.repeat(3)}Si quiere me puedo suscribir a algo, usted me dice.`;
  check('a long real note is not thrown out for one word', vn.transcriptVerdict({ ...good, text: long }).ok, true);
  check('every segment says no speech', vn.transcriptVerdict({ ...good, segments: [seg(0, 2, -0.4, 0.91), seg(2, 4, -0.5, 0.8)] }).reason, 'no_speech');
  check('one quiet stretch does not sink a spoken note', vn.transcriptVerdict({ ...good, segments: [seg(0, 2, -0.4, 0.91), seg(2, 12, -0.3, 0.05)] }).ok, true);
  check('low confidence over most of the audio', vn.transcriptVerdict({ ...good, segments: [seg(0, 1, -0.2), seg(1, 12, -1.4)] }).reason, 'low_confidence');
  check('a short unsure start does not sink a clear note', vn.transcriptVerdict({ ...good, segments: [seg(0, 1, -1.6), seg(1, 12, -0.25)] }).ok, true);
  check('an answer without segments is judged by its text', vn.transcriptVerdict({ text: 'Sí, me interesa', language: 'spanish', duration: 2.1 }).ok, true);
  check('a plain string works (the old text format)', vn.transcriptVerdict('Sí, claro').text, 'Sí, claro');
  check('garbage in is refused, never thrown', [vn.transcriptVerdict(null).reason, vn.transcriptVerdict(undefined).reason, vn.transcriptVerdict({}).reason], ['no_text', 'no_text', 'no_text']);
  check('a transcript is capped', vn.transcriptVerdict({ ...good, text: 'palabra '.repeat(2000) }).text.length, vn.CONFIG.maxChars);
}

// ── the thread after transcription, and what the guardian does with it ──
{
  const said = `Hola, mire, le cuento. ${'Nosotros vendemos software de inventario a ferreterías y cobramos por implementación. '.repeat(9)}Me interesa ver cómo funciona.`;
  const greet = outMsg(2 * H, 'Hola Marco, cómo le va? Pregunta, su negocio es de coaching o servicios?');
  const note = voice(10 * MIN);
  const thread = [greet, note];
  const before = hr.analyzeThread(thread, { leadChannels: pg.GUARDIAN_LEAD_CHANNELS });
  check('before: the run is media', pg.waitingHasMedia(before), true);
  check('before: the guardian hands it to Sebastián', pg.decideAction({ analysis: before, intent: 'unclear', verdict: 'normal', signals: {}, thread: pg.threadState(thread), contact: { phone: '+506' }, stageId: pg.STAGES.INITIAL_CONTACT, now: NOW }).reason, 'media');
  const heard = vn.applyTranscripts(thread, new Map([[note.id, said]]));
  check('the original thread is not touched', [thread[1].body, thread[1].attachments.length, thread[1].voiceNote], ['', 1, undefined]);
  check('the note now reads as text', [heard[1].body.startsWith(`${vn.MARK} Hola, mire`), heard[1].attachments, heard[1].voiceNote], [true, [], true]);
  check('other messages are the same objects', heard[0] === thread[0], true);
  check('no transcripts, same thread back', vn.applyTranscripts(thread, new Map()) === thread, true);
  const after = hr.analyzeThread(heard, { leadChannels: pg.GUARDIAN_LEAD_CHANNELS });
  check('after: the run is no longer media', pg.waitingHasMedia(after), false);
  check('after: the lead quote carries what he said', after.quote.startsWith(`${vn.MARK} Hola, mire, le cuento.`), true);
  const d = pg.decideAction({ analysis: after, intent: 'interested', verdict: 'normal', signals: {}, thread: pg.threadState(heard), contact: { phone: '+506' }, stageId: pg.STAGES.INITIAL_CONTACT, now: NOW });
  check('after: Max drafts the reply like for any text', [d.kind, d.step, d.channel], ['reply', 'reply', 'whatsapp']);
  const hot = pg.decideAction({ analysis: after, intent: 'question', verdict: 'hot', signals: { faqCovered: false }, thread: pg.threadState(heard), contact: { phone: '+506' }, stageId: pg.STAGES.INITIAL_CONTACT, now: NOW });
  check('after: a hot question outside the FAQ is still a signal', hot.kind, 'signal');
  const half = vn.applyTranscripts([greet, note, voice(9 * MIN, 'foto.jpeg')], new Map([[note.id, said]]));
  check('a photo next to the note still makes the run media', pg.waitingHasMedia(hr.analyzeThread(half, { leadChannels: pg.GUARDIAN_LEAD_CHANNELS })), true);

  const forPrompt = pg.threadForPrompt(heard);
  check('the drafter reads the whole note, past the 600 characters of a typed message', forPrompt.includes('Me interesa ver cómo funciona.') && said.length > 700, true);
  const typed = pg.threadForPrompt([greet, inMsg(10 * MIN, said)]);
  check('a typed message is still cut at 600', typed.includes('Me interesa ver cómo funciona.'), false);
  const cp = pg.buildClassifierPrompt({ contactName: 'Marco', tail: after.tail, faq: '' });
  check('the classifier reads the whole note too', cp.includes('Me interesa ver cómo funciona.'), true);
  check('the classifier is told what the mark means', cp.includes(`starts with "${vn.MARK}" is a voice note`), true);
  const dp = pg.buildDraftPrompt({ action: { step: 'reply' }, thread: forPrompt, contactName: 'Marco', intentLabel: 'interesado', stageName: 'Initial Contact', faq: '', channel: 'whatsapp' });
  check('the drafter is told how to read a transcribed note', new RegExp(`empieza con "\\${vn.MARK.slice(0, -1)}\\]" es una nota de voz`).test(dp.system) && /Nunca le diga que su audio fue transcrito/.test(dp.system), true);
  const rp = pg.buildReviewPrompt({ thread: forPrompt, draft: 'Excelente.', contactName: 'Marco', channel: 'whatsapp' });
  check('the reviewer knows dictation slips are normal in a transcript', /nota de voz que una máquina pasó a texto: trae errores de dictado y eso es normal/.test(rp.system), true);
  check('no em dash in the three prompts', /\u2014/.test(cp + dp.system + rp.system), false);
  check('a draft that copies the mark is invalid', pg.validateDraft(`${vn.MARK} Excelente, cuénteme más.`, { channel: 'whatsapp' }).ok, false);

  check('body cap: a voice note keeps its transcript', vn.bodyCap(heard[1], 600) > vn.CONFIG.maxChars, true);
  check('body cap: a typed message keeps the base', vn.bodyCap(thread[0], 600), 600);

  // The card thread.
  const noteText = vn.transcriptNote(heard, { since: NOW - 2 * H });
  check('the card thread opens by saying what it is', noteText.startsWith('🎙️ Nota de voz transcrita por Max (puede traer errores de dictado; el audio está en la conversación):\n> Hola, mire, le cuento.'), true);
  check('the mark is not repeated in the card thread', noteText.includes(vn.MARK), false);
  const two = vn.applyTranscripts([greet, note, voice(8 * MIN)], new Map([[note.id, 'primera'], [`m${seq}`, 'segunda']]));
  check('two notes, in order', vn.transcriptNote(two, { since: 0 }), '🎙️ 2 notas de voz transcritas por Max (puede traer errores de dictado; el audio está en la conversación):\n> primera\n> segunda');
  check('a note we already answered is not in the card thread', vn.transcriptNote(heard, { since: NOW }), '');
  check('no voice note, no thread message', vn.transcriptNote(thread, { since: 0 }), '');
  const huge = vn.applyTranscripts(thread, new Map([[note.id, 'palabra '.repeat(700)]]));
  check('the card thread is capped', vn.transcriptNote(huge, { since: 0 }).length <= 3800, true);
  check('no em dash in the card thread', /\u2014/.test(noteText), false);
}

// ── a rejected key is the account, not the audio ──
{
  check('401 from OpenAI', vn.isAccountError({ status: 401, message: '401 Incorrect API key provided' }), true);
  check('the message alone', vn.isAccountError(new Error('Incorrect API key provided: sk-proj-****')), true);
  check('out of quota', vn.isAccountError({ status: 429, code: 'insufficient_quota', message: 'You exceeded your current quota' }), true);
  check('a plain rate limit is not', vn.isAccountError({ status: 429, message: 'Rate limit reached' }), false);
  check('a server error is not', vn.isAccountError({ status: 500, message: 'server error' }), false);
  check('a failed download is not', vn.isAccountError(new Error('download 404')), false);
  check('nothing is not', vn.isAccountError(null), false);
  check('temp file name keeps letters and digits only', vn.sendName({ id: '../../etc/pa ss.wd', sendExt: 'ogg' }), 'voz_etcpasswd.ogg');
  check('temp file name without an id', vn.sendName({ id: '', sendExt: 'mp4' }), 'voz_nota.mp4');
}

// ── index.js wiring (read as text: the file has I/O at load) ──
{
  const SRC = require('fs').readFileSync(require('path').join(__dirname, '..', 'index.js'), 'utf8');
  check('index: on by default, GUARDIAN_VOICE_NOTES=off turns it off', /const GUARDIAN_VOICE_NOTES = String\(process\.env\.GUARDIAN_VOICE_NOTES \|\| 'on'\)\.toLowerCase\(\) !== 'off';/.test(SRC), true);
  const settle = SRC.indexOf("if (now - analysis.newestAt < guardian.CONFIG.settleMs) { skip('settling'); return; }");
  const hear = SRC.indexOf('await guardianVoiceTranscripts(guardianVoice.waitingVoiceNotes(analysis.tail, { since, now }), stats, now)');
  const classify = SRC.indexOf('cls = await guardianClassify(c, analysis, correlationId);');
  check('index: voice notes are read after the settle wait and before the classifier', settle > 0 && hear > settle && classify > hear, true);
  check('index: only a run that is media is sent to be transcribed', /if \(GUARDIAN_VOICE_NOTES && guardian\.waitingHasMedia\(analysis\)\) \{/.test(SRC), true);
  check('index: the thread and the waiting run are read again with the transcript', /messages = guardianVoice\.applyTranscripts\(messages, heard\);\s+thread = guardian\.threadState\(messages, \{ isAutomatedBody: strikeIsAutomatedBody \}\);\s+analysis = waitingRun\(messages\) \|\| analysis;/.test(SRC), true);
  check('index: the download never follows a redirect', /await fetch\(note\.url, \{ redirect: 'error', signal: ctl\.signal \}\)/.test(SRC), true);
  check('index: only a file that is audio reaches Whisper', /const kind = guardianVoice\.fileKind\(buf, note\.ext\);\s+if \(kind !== 'audio'\) \{ refuse\(kind\); continue; \}/.test(SRC), true);
  check('index: the transcript is judged before it is used', /const verdict = guardianVoice\.transcriptVerdict\(await transcribeAudio\(buf, guardianVoice\.sendName\(note\), \{ verbose: true, timeoutMs: guardianVoice\.CONFIG\.transcribeTimeoutMs \}\)\);/.test(SRC) && /if \(!verdict\.ok\) \{ refuse\(verdict\.reason\); continue; \}/.test(SRC), true);
  check('index: a rejected key pauses the calls and tells Ron by DM', /if \(guardianVoice\.isAccountError\(err\)\) \{\s+_guardianVoicePausedUntil = now \+ guardianVoice\.CONFIG\.pauseAfterAccountErrorMs;/.test(SRC) && /channel: RON_SLACK_ID,\s+text: '⚠️ Max no puede transcribir las notas de voz/.test(SRC), true);
  check('index: the key alert is once a day, remembered by the process and by the store', /if \(_guardianVoiceAlertDay === day\) return;\s+const key = `\$\{GUARDIAN_KEY\}:voice-key-alert:\$\{day\}`;\s+const told = \(await hotReadKnowledge\(\[key\]\)\)\.has\(key\);\s+_guardianVoiceAlertDay = day;\s+if \(told\) return;/.test(SRC), true);
  check('index: the key alert carries no error text and no key', /text: '⚠️ Max no puede transcribir las notas de voz de los prospectos: OpenAI rechazó la llave o la cuenta \(variable OPENAI_API_KEY en Railway\)\.[^']*',\s+\}\);/.test(SRC), true);
  check('index: Slack audio still asks Whisper for plain text', /response_format: verbose \? 'verbose_json' : 'text'/.test(SRC) && /async function transcribeAudio\(fileBuffer, filename, \{ verbose = false, timeoutMs = null \} = \{\}\)/.test(SRC), true);
  check('index: a transcribed note has its own verdict key', /const verdictId = \(analysis\.tail \|\| \[\]\)\.some\(\(m\) => m && m\.voiceNote\) \? `\$\{analysis\.newestId\}:voz` : analysis\.newestId;/.test(SRC), true);
  check('index: older voice notes are read only when a draft is written', /if \(needsDraft\) \{[\s\S]{0,400}guardianVoice\.contextVoiceNotes\(messages, \{ now \}\)[\s\S]{0,200}d = await guardianDraft\(\{ action, messages: forDraft, convo: c, cls, stageName \}, correlationId\);/.test(SRC), true);
  check('index: the transcript goes in the card thread', /const heardNote = analysis \? guardianVoice\.transcriptNote\(messages, \{ since: analysis\.lastAnswerAt \|\| 0 \}\) : '';/.test(SRC), true);
}

// ── the download-and-transcribe block of index.js, run for real with stubs ──
// The block is cut out of index.js as text and run with a fake network, a fake
// Whisper, a fake knowledge store and a fake Slack, so what ships is what runs
// here. Each `load()` is a fresh process: its own cache, day count and pause.
async function ioChecks() {
  const SRC = require('fs').readFileSync(require('path').join(__dirname, '..', 'index.js'), 'utf8');
  const from = SRC.indexOf('const _guardianVoiceCache = new Map();');
  const to = SRC.indexOf('\n// An email thread comes back as ONE message', from);
  check('io: the block is found in index.js', from > 0 && to > from, true);
  if (!(from > 0 && to > from)) return;
  const block = SRC.slice(from, to);

  const OGG = Buffer.concat([Buffer.from('OggS', 'latin1'), Buffer.alloc(60)]);
  const box = (type, payload = Buffer.alloc(0)) => { const b = Buffer.alloc(8 + payload.length); b.writeUInt32BE(8 + payload.length, 0); b.write(type, 4, 'latin1'); payload.copy(b, 8); return b; };
  const hdlr = (kind) => box('hdlr', Buffer.concat([Buffer.alloc(8), Buffer.from(kind, 'latin1'), Buffer.alloc(12)]));
  const VIDEO = Buffer.concat([box('ftyp', Buffer.from('mp42\0\0\0\0mp42isom', 'latin1')), box('moov', Buffer.concat([hdlr('vide'), hdlr('soun')])), Buffer.alloc(32)]);
  const GOOD = { text: 'Hola, tengo una consultora y me interesa.', language: 'spanish', duration: 12.4, segments: [{ start: 0, end: 12.4, avg_logprob: -0.2, no_speech_prob: 0.02 }] };
  const note = (id, ext = 'ogg') => ({ id, url: `${STORE}/${id}.${ext}`, ext, sendExt: vn.SEND_EXT[ext], at: NOW - 10 * MIN, offHost: false });
  const rejected = () => Object.assign(new Error('401 Incorrect API key provided: sk-proj-xxxx'), { status: 401, code: 'invalid_api_key' });

  function load({ files = {}, whisper = async () => GOOD, stored = new Set(), storeFails = false, on = true, config = {} } = {}) {
    const calls = { fetch: [], whisper: [], bodyReads: 0, dms: [], stored: [] };
    const fetchStub = async (url, opts) => {
      calls.fetch.push({ url, opts });
      const f = files[url];
      if (f instanceof Error) throw f;
      if (!f) return { ok: false, status: 404, headers: { get: () => null }, arrayBuffer: async () => new ArrayBuffer(0) };
      return {
        ok: true, status: 200,
        headers: { get: (k) => (k === 'content-length' ? String(f.length != null && !Buffer.isBuffer(f) ? f.length : f.length) : null) },
        arrayBuffer: async () => { calls.bodyReads++; return Buffer.isBuffer(f) ? f : f.body; },
      };
    };
    const whisperStub = async (buf, name, opts) => { calls.whisper.push({ bytes: buf.length, name, opts }); return whisper(calls.whisper.length); };
    const quiet = { warn() {}, log() {}, error() {} };
    const api = new Function(
      'fetch', 'transcribeAudio', 'guardian', 'guardianVoice', 'hotReadKnowledge', 'upsertKnowledge', 'slack', 'RON_SLACK_ID', 'GUARDIAN_KEY', 'GUARDIAN_VOICE_NOTES', 'console',
      `${block}\nreturn { guardianVoiceTranscripts, guardianVoiceKeyAlert };`,
    )(
      fetchStub, whisperStub, pg, { ...vn, CONFIG: { ...vn.CONFIG, ...config } },
      async (keys) => new Map(keys.filter((k) => stored.has(k)).map((k) => [k, 'sent'])),
      async (kind, key, value) => { if (storeFails) throw new Error('store down'); calls.stored.push({ kind, key, value }); stored.add(key); },
      { client: { chat: { postMessage: async (m) => { calls.dms.push(m); return { ok: true }; } } } },
      'U_RON', 'guardian', on, quiet,
    );
    return { ...api, calls };
  }

  // 1. A WhatsApp voice note is downloaded, transcribed and remembered.
  {
    const n = note('abc123');
    const g = load({ files: { [n.url]: OGG } });
    const stats = {};
    const out = await g.guardianVoiceTranscripts([n], stats, NOW);
    check('io: the transcript comes back by message id', [...out], [['abc123', GOOD.text]]);
    check('io: the run log counts it', stats.voice, { transcribed: 1, cached: 0, refused: 0, failed: 0, seconds: 12 });
    check('io: the download follows no redirect and can be aborted', [g.calls.fetch[0].url, g.calls.fetch[0].opts.redirect, typeof g.calls.fetch[0].opts.signal.aborted], [n.url, 'error', 'boolean']);
    check('io: Whisper gets the bytes, a clean name, the full answer and a time limit', g.calls.whisper, [{ bytes: OGG.length, name: 'voz_abc123.ogg', opts: { verbose: true, timeoutMs: vn.CONFIG.transcribeTimeoutMs } }]);
    const again = await g.guardianVoiceTranscripts([n], stats, NOW + 15 * MIN);
    check('io: the next run reuses it and spends nothing', [[...again], g.calls.fetch.length, g.calls.whisper.length, stats.voice.cached], [[['abc123', GOOD.text]], 1, 1, 1]);
  }
  // 2. A video never reaches Whisper, and is not downloaded twice.
  {
    const n = note('vid1', 'mp4');
    const g = load({ files: { [n.url]: VIDEO } });
    const stats = {};
    const out = await g.guardianVoiceTranscripts([n], stats, NOW);
    check('io: a video is refused before Whisper', [out.size, g.calls.whisper.length, stats.voice.refused], [0, 0, 1]);
    await g.guardianVoiceTranscripts([n], stats, NOW + 15 * MIN);
    check('io: a refused file is not downloaded again', g.calls.fetch.length, 1);
  }
  // 3. A file over the size cap is refused by its declared length, body unread.
  {
    const n = note('big1');
    const g = load({ files: { [n.url]: { length: vn.CONFIG.maxBytes + 1, body: OGG } } });
    const stats = {};
    const out = await g.guardianVoiceTranscripts([n], stats, NOW);
    check('io: too big is refused without reading the body', [out.size, g.calls.bodyReads, g.calls.whisper.length, stats.voice.refused], [0, 0, 0, 1]);
  }
  // 4. A download that fails is a failure, tried again another run.
  {
    const n = note('gone1');
    const g = load({ files: {} });
    const stats = {};
    const out = await g.guardianVoiceTranscripts([n], stats, NOW);
    check('io: a 404 is a failure, nothing transcribed, no alert', [out.size, stats.voice.failed, g.calls.whisper.length, g.calls.dms.length], [0, 1, 0, 0]);
    await g.guardianVoiceTranscripts([n], stats, NOW + 15 * MIN);
    check('io: a failed download is tried again', g.calls.fetch.length, 2);
    const r = note('redir1');
    const g2 = load({ files: { [r.url]: new TypeError('fetch failed: unexpected redirect') } });
    const s2 = {};
    check('io: a redirect ends as a failure, never thrown to the guardian', [(await g2.guardianVoiceTranscripts([r], s2, NOW)).size, s2.voice.failed], [0, 1]);
  }
  // 5. A transcript the checks reject is refused and remembered.
  {
    const n = note('quiet1');
    const g = load({ files: { [n.url]: OGG }, whisper: async () => ({ text: 'Subtítulos realizados por la comunidad de Amara.org', language: 'spanish', duration: 3 }) });
    const stats = {};
    const out = await g.guardianVoiceTranscripts([n], stats, NOW);
    check('io: an invented transcript is refused', [out.size, stats.voice.refused, stats.voice.transcribed], [0, 1, 0]);
    await g.guardianVoiceTranscripts([n], stats, NOW + 15 * MIN);
    check('io: and Whisper is not paid for it twice', g.calls.whisper.length, 1);
  }
  // 6. A rejected key: pause, one DM to Ron, nothing else changes.
  {
    const a = note('k1'), b = note('k2'), c = note('k3'), d = note('k4');
    const g = load({ files: { [a.url]: OGG, [b.url]: OGG, [c.url]: OGG, [d.url]: OGG }, whisper: async () => { throw rejected(); } });
    const stats = {};
    const out = await g.guardianVoiceTranscripts([a, b], stats, NOW);
    check('io: rejected key: nothing transcribed, the second note is not even downloaded', [out.size, stats.voice.failed, stats.voice.refused, stats.voice.keyRejected, g.calls.fetch.length], [0, 1, 1, true, 1]);
    check('io: Ron gets one DM', [g.calls.dms.length, g.calls.dms[0].channel], [1, 'U_RON']);
    check('io: the DM carries no error text and no key', /sk-|401|Incorrect/.test(g.calls.dms[0].text), false);
    check('io: the day is stored without a date in the value', g.calls.stored, [{ kind: 'process', key: `guardian:voice-key-alert:${pg.crDay(NOW)}`, value: 'sent' }]);
    await g.guardianVoiceTranscripts([c], stats, NOW + 30 * MIN);
    check('io: during the pause OpenAI is not called', [g.calls.whisper.length, g.calls.fetch.length], [1, 1]);
    await g.guardianVoiceTranscripts([c], stats, NOW + 61 * MIN);
    check('io: after the pause it tries again, and the same day brings no second DM', [g.calls.whisper.length, g.calls.dms.length], [2, 1]);
    await g.guardianVoiceTranscripts([d], stats, NOW + 26 * 60 * MIN);
    check('io: the next day brings one more DM', g.calls.dms.length, 2);
  }
  // 7. The alert across deploys and with a broken store.
  {
    const n = note('k5');
    const told = load({ files: { [n.url]: OGG }, whisper: async () => { throw rejected(); }, stored: new Set([`guardian:voice-key-alert:${pg.crDay(NOW)}`]) });
    await told.guardianVoiceTranscripts([n], {}, NOW);
    check('io: a new deploy the same day does not DM again', told.calls.dms.length, 0);
    const broken = load({ files: { [n.url]: OGG, [note('k6').url]: OGG }, whisper: async () => { throw rejected(); }, storeFails: true });
    await broken.guardianVoiceTranscripts([n], {}, NOW);
    await broken.guardianVoiceTranscripts([note('k6')], {}, NOW + 61 * MIN);
    check('io: a store that cannot write still means one DM a day, not one an hour', broken.calls.dms.length, 1);
  }
  // 8. A plain OpenAI error is not the key: no pause, no DM.
  {
    const a = note('e1'), b = note('e2');
    let first = true;
    const g = load({ files: { [a.url]: OGG, [b.url]: OGG }, whisper: async () => { if (first) { first = false; throw Object.assign(new Error('server error'), { status: 500 }); } return GOOD; } });
    const stats = {};
    const out = await g.guardianVoiceTranscripts([a, b], stats, NOW);
    check('io: one failed call does not stop the next note', [[...out.keys()], stats.voice.failed, stats.voice.transcribed, g.calls.dms.length], [['e2'], 1, 1, 0]);
  }
  // 9. The day cap and the switch.
  {
    const notes = ['d1', 'd2', 'd3'].map((id) => note(id));
    const g = load({ files: Object.fromEntries(notes.map((n) => [n.url, OGG])), config: { maxPerDay: 2 } });
    const stats = {};
    const out = await g.guardianVoiceTranscripts(notes, stats, NOW);
    check('io: the day cap holds', [out.size, stats.voice.refused, g.calls.whisper.length], [2, 1, 2]);
    const tomorrow = await g.guardianVoiceTranscripts([notes[2]], stats, NOW + 26 * 60 * MIN);
    check('io: the cap starts again the next day', tomorrow.size, 1);
    const off = load({ files: { [notes[0].url]: OGG }, on: false });
    const s = {};
    check('io: switched off, nothing is downloaded', [(await off.guardianVoiceTranscripts([notes[0]], s, NOW)).size, off.calls.fetch.length, s.voice], [0, 0, undefined]);
    check('io: no notes, no work', [(await g.guardianVoiceTranscripts([], {}, NOW)).size, (await g.guardianVoiceTranscripts(null, {}, NOW)).size], [0, 0]);
  }
}

ioChecks().catch((err) => { failures++; console.error(`FAIL io checks threw: ${err && err.stack ? err.stack : err}`); }).then(() => {
  if (failures > 0) { console.error(`\n${failures} check(s) failed`); process.exit(1); }
  console.log('\nall voice note checks passed');
});
