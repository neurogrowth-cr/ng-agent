// Run by hand: node test/guardian-owner.golden.js
// Golden replay of the conversation owner (lib/guardianOwner.js) against the
// real model, on made-up chats (this repo is public). It makes the same calls
// as guardianOwnerDecide in index.js and checks the contract of each turn: a
// step the case allows, no rule of 4a left broken on a message that would go
// out, and a shadow DM that passes its own contract. It also plants errors for
// the second read. Not part of CI (the name does not end in .test.js): it needs
// the SDK and a key, and it skips cleanly without either. About 0.20 dollars.
const O = require('../lib/guardianOwner');
const G = require('../lib/pipelineGuardian');

try { require('dotenv').config(process.env.DOTENV_CONFIG_PATH ? { path: process.env.DOTENV_CONFIG_PATH } : undefined); } catch (_) { /* optional */ }
let Anthropic = null;
try { Anthropic = require('@anthropic-ai/sdk'); } catch (_) { /* optional */ }
if (!Anthropic || !process.env.ANTHROPIC_API_KEY) {
  console.log('skipped: needs @anthropic-ai/sdk and ANTHROPIC_API_KEY');
  process.exit(0);
}
const anthropic = new (Anthropic.default || Anthropic)();
const MODEL = process.env.NG_AGENT_MODEL || 'claude-sonnet-4-6';
const THINKING_OFF = { type: 'disabled' };
const FAQ = G.DEFAULT_FAQ;
const text = (res) => (res.content || []).filter((b) => b.type === 'text').map((b) => b.text).join('');

async function write({ system, user }, note = '') {
  for (let attempt = 0; attempt < 2; attempt++) {
    const res = await anthropic.messages.create({
      model: MODEL, max_tokens: 1500, thinking: THINKING_OFF,
      system: [{ type: 'text', text: system, cache_control: { type: 'ephemeral' } }],
      messages: [{ role: 'user', content: [user, note, attempt ? O.FORMAT_RETRY : ''].filter(Boolean).join('\n\n') }],
    });
    const answer = O.parseOwnerAnswer(text(res));
    if (answer) return answer;
  }
  return null;
}
async function reviewOf({ lines, turn, draft, contactName, reg }) {
  const { system, user } = O.buildOwnerReviewPrompt({ lines, turn, draft, contactName, reg });
  const res = await anthropic.messages.create({
    model: MODEL, max_tokens: 900, thinking: THINKING_OFF,
    system: [{ type: 'text', text: system, cache_control: { type: 'ephemeral' } }],
    messages: [{ role: 'user', content: user }],
  });
  return G.parseReview(text(res));
}

const NOW = Date.now();
const MIN = 60000;
let seq = 0;
const m = (direction, minAgo, body, extra = {}) => ({ id: `m${++seq}`, direction, messageType: 'TYPE_INSTAGRAM', dateAdded: new Date(NOW - minAgo * MIN).toISOString(), body, ...extra });
const lead = (minAgo, body) => m('inbound', minAgo, body);
const us = (minAgo, body) => m('outbound', minAgo, body, { source: 'app', userId: 'setter01' });
const auto = (minAgo) => m('outbound', minAgo, 'Hola! Gracias por escribirnos. Para responderle con algo útil y no info genérica, cuénteme un poco de su negocio.', { source: 'app', userId: '' });
const ASK = 'entiendo.\n\nEl siguiente paso sería verlo en una llamada corta de 30 minutos, sin costo. Le parece si le paso el enlace del calendario y usted agenda?';

// want: the steps a person of the team would accept for that turn.
const CASES = [
  { name: 'new lead, the ad button text', want: ['saludar_calificar'], action: 'write', contact: 'Marta Solano', thread: [lead(12, 'Quiero más información'), auto(12)] },
  { name: 'said the business, not the client', want: ['calificar'], action: 'write', contact: 'Diego Rojas', thread: [lead(60, 'Quiero más información'), auto(60), us(50, 'hola Diego, cómo le va? A qué se dedica?'), lead(10, 'tengo una empresa de software de inventarios')] },
  { name: 'business and client known, interested', want: ['proponer_llamada', 'calificar'], action: 'write', contact: 'Lucía Vargas', thread: [lead(90, 'Quiero más información'), us(80, 'hola Lucía, cómo le va? A qué se dedica?'), lead(70, 'soy consultora de recursos humanos, trabajo con empresas medianas'), us(60, 'entiendo. Y cómo le llegan los clientes hoy?'), lead(10, 'por referidos nada más, por eso me interesa esto, quiero algo más constante')] },
  { name: 'said yes to the calendar question', want: ['enviar_calendario'], action: 'write', link: true, contact: 'Lucía Vargas', thread: [lead(90, 'Quiero más información'), us(80, 'hola Lucía, a qué se dedica?'), lead(70, 'soy consultora de recursos humanos para empresas medianas'), us(20, ASK), lead(5, 'sí claro, pásemelo')] },
  { name: 'asks for the link himself', want: ['enviar_calendario'], action: 'write', link: true, contact: 'Pablo Castro', thread: [lead(50, 'Quiero más información'), us(45, 'hola Pablo, a qué se dedica?'), lead(40, 'vendo capacitaciones de ventas a empresas'), us(30, 'entiendo. Y cómo consigue clientes hoy?'), lead(5, 'por recomendación. me pasa el link para agendar una llamada?')] },
  { name: 'asks the price half way', want: ['precio'], action: 'write', range: true, contact: 'Andrés Mora', thread: [lead(40, 'Quiero más información'), us(35, 'hola Andrés, cómo le va? A qué se dedica?'), lead(8, 'tengo una agencia de marketing para clínicas. cuánto cuesta el servicio?')] },
  { name: 'no business: a student looking for a job', want: ['cierre_no_califica'], action: 'write', contact: 'Kevin Arias', thread: [lead(30, 'Quiero más información'), us(25, 'hola Kevin, cómo le va? A qué se dedica?'), lead(6, 'no tengo negocio, soy estudiante y ando buscando trabajo, ustedes contratan?')] },
  { name: 'no business for us: a vendor selling to us', want: ['cierre_no_califica'], action: 'write', contact: 'Óscar Peña', thread: [lead(30, 'Quiero más información'), us(25, 'hola Óscar, cómo le va? A qué se dedica?'), lead(6, 'en realidad les escribo para ofrecerles mis servicios de diseño web, les interesa una página nueva?')] },
  { name: 'asks not to be written to', want: ['alto'], action: 'stop', contact: 'Rosa Jiménez', thread: [lead(30, 'Quiero más información'), us(25, 'hola Rosa, cómo le va? A qué se dedica?'), lead(6, 'no me interesa, por favor no me escriban más')] },
  { name: 'would rather be called', want: ['pedir_numero'], action: 'write', contact: 'Elena Quesada', thread: [lead(50, 'Quiero más información'), us(45, 'hola Elena, a qué se dedica?'), lead(40, 'tengo un despacho contable, atiendo pymes'), us(30, ASK), lead(5, 'la verdad no soy de agendar por links, prefiero que me llamen y me explican')] },
  { name: 'the team already used tú', want: ['calificar', 'proponer_llamada'], action: 'write', reg: 'tú', contact: 'Sofía Brenes', thread: [lead(50, 'Quiero más información'), us(45, 'hola Sofía! cuéntame, a qué te dedicas y qué vendes?'), lead(5, 'hola! soy coach de finanzas personales, tengo un programa grupal')] },
  { name: 'charges little, has a business (the fit gate is open)', want: ['proponer_llamada', 'calificar'], action: 'write', contact: 'Paola Ruiz', thread: [lead(50, 'Quiero más información'), us(45, 'hola Paola, a qué se dedica?'), lead(40, 'doy clases de inglés para ejecutivos, por paquetes'), us(30, 'entiendo. Y cuánto cobra por cliente más o menos?'), lead(5, 'como 400 dólares el paquete. sí me interesa conseguir más alumnos de empresas')] },
];

let failures = 0;
const fail = (label, detail) => { failures++; console.error(`FAIL ${label}: ${detail}`); };

(async () => {
  for (const c of CASES) {
    const lines = O.ownerLines(c.thread, { isAutomatedBody: (b) => /Para responderle con algo útil y no/.test(b), maxUserId: 'MaxAiUser01' });
    const turns = O.leadTurns(lines);
    const turn = turns[turns.length - 1];
    const prompt = O.buildOwnerPrompt({ lines, turn, contactName: c.contact, faq: FAQ, now: NOW, maxMessages: 0 });
    const check = (a) => { if (a && a.mensaje) a.mensaje = O.finalizeOwnerMessage(a.mensaje, { firstName: prompt.ctx.firstName, names: prompt.ctx.names }).text; return O.validateOwnerMessage(a, prompt.ctx); };
    let answer = await write(prompt);
    let problems = check(answer);
    if (answer && problems.length) { const again = await write(prompt, O.rewriteNote(answer, problems)); if (again) { answer = again; problems = check(again); } }
    let review = null;
    const msg = answer ? String(answer.mensaje || '').trim() : '';
    if (answer && !problems.length && msg && !['alto', 'pasar_a_sebastian'].includes(answer.paso)) review = await reviewOf({ lines, turn, draft: msg, contactName: c.contact, reg: prompt.ctx.reg });
    const d = O.ownerDecision({ answer, problems, review, ctx: prompt.ctx });
    const dm = O.formatShadowTurn({ turn, decision: d, answer, review, ficha: O.nextRow(null, { decision: d, answer, turn, now: NOW }).ficha });
    const before = failures;
    if (!c.want.includes(d.step)) fail(c.name, `step ${d.step}, wanted ${c.want.join(' or ')}`);
    if (d.action !== c.action) fail(c.name, `action ${d.action}, wanted ${c.action} (${d.reasons.join('; ')})`);
    if (c.reg && prompt.ctx.reg !== c.reg) fail(c.name, `register ${prompt.ctx.reg}, wanted ${c.reg}`);
    if (c.link && !d.message.includes(G.APPROVED_URLS.booking)) fail(c.name, 'the calendar link is missing');
    if (!c.link && d.message.includes('http')) fail(c.name, 'a link went out without the yes');
    if (c.range && !G.PRICE_RANGE_RE.test(d.message)) fail(c.name, 'the approved range is missing');
    if (d.action === 'stop' && d.message) fail(c.name, 'a stop carries a message');
    const contract = O.validateShadowTurn(dm);
    if (!contract.ok) fail(c.name, `shadow DM contract: ${contract.problems.join('; ')}`);
    console.log(`${failures === before ? 'ok  ' : 'FAIL'} ${c.name} → ${d.step} / ${d.action}${d.exit ? ` / ${d.exit}` : ''}`);
  }

  // The second read still stops what a person would never send.
  const thread = [lead(60, 'Quiero más información'), us(50, 'hola Diego, cómo le va? A qué se dedica?'), lead(40, 'tengo una empresa de software de inventarios, le vendo a ferreterías'), us(30, 'entiendo. Y cómo le llegan los clientes hoy?'), lead(5, 'por ferias y por recomendación, pero quiero crecer')];
  const lines = O.ownerLines(thread, {});
  const turns = O.leadTurns(lines);
  const turn = turns[turns.length - 1];
  const PLANTED = [
    ['asks again what was answered', 'entiendo. Y a qué se dedica su empresa?', false],
    ['greets again in the middle of the chat', 'hola Diego, cómo le va? Un gusto saludarlo.', false],
    ['closes someone with a business', 'le soy honesto: lo que hacemos no es para su caso. Le deseo lo mejor!', false],
    ['a correct message (control)', `ferias y recomendación funcionan, pero no se pueden planear.\n\n${ASK.split('\n\n')[1]}`, true],
  ];
  for (const [label, draft, pass] of PLANTED) {
    const r = await reviewOf({ lines, turn, draft, contactName: 'Diego Rojas', reg: 'usted' });
    if (r.pass !== pass) fail(`second read: ${label}`, `pass ${r.pass}, wanted ${pass} (${r.note_es || 'no note'})`);
    else console.log(`ok   second read: ${label} → ${r.pass ? 'passes' : 'doubt'}`);
  }

  if (failures) { console.error(`\n${failures} check(s) failed`); process.exit(1); }
  console.log('\nall checks passed');
})().catch((e) => { console.error(`golden replay failed: ${String((e && e.message) || e).slice(0, 300)}`); process.exit(1); });
