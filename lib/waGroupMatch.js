// Client WhatsApp groups: match new groups to active clients. Pure logic.
// Recipe: ~/automations/ops/recipes/wa-group-match.md
//
// Ron, 2026-12-16: a new client's WhatsApp group arrives switched off
// (ng-sentinel stores candidates with monitored=false). Every morning Max
// compares the switched-off groups with the active clients in the portal:
//   auto  = exactly one active client matches strongly, and that client has no
//           group on yet: Max switches the group on and links it.
//   ask   = a weaker or shared match on a group first seen since the last run:
//           Max asks Ron in a DM (✅ switch on, ❌ leave off).
//   none  = no active client matches (sales groups, ex-clients): stays off,
//           nobody is asked.
// "Strong" = at least two words of the client's portal name appear as whole
// words in the group name (accents and case ignored, generic words skipped).

// Words that never identify a client: our own naming, legal suffixes, joiners.
const GENERIC = new Set([
  'linkedin', 'linkedln', 'linkedkn', 'linkedim', 'flywheel', 'flywhee', 'neurogrowth', 'neurogrowht', 'neuro', 'growth',
  'rolex', 'patek', 'diy', 'estudiante', 'estudiantes', 'support', 'group', 'grupo', 'webinar',
  'de', 'del', 'la', 'las', 'los', 'el', 'y', 'e', 'and', 'the', 'x', 'en', 'con', 'para',
  'sa', 'srl', 'rl', 'sc', 'inc', 'llc', 'ltd', 'cr', 'costa', 'rica',
  // Business words many clients share: a match on one of them alone means nothing.
  'consulting', 'consultora', 'consultores', 'solutions', 'services', 'asesor', 'asesores', 'financiero', 'coach',
]);

function fold(s) {
  return String(s || '').normalize('NFD').replace(/[̀-ͯ]/g, '').toLowerCase();
}

function words(s) {
  return fold(s).split(/[^a-z0-9]+/).filter((w) => w.length >= 3 && !GENERIC.has(w));
}

// Score one group name against one client name.
function scorePair(groupName, clientName) {
  const g = new Set(words(groupName));
  const c = [...new Set(words(clientName))];
  if (!c.length) return { matched: 0, total: 0, words: [] };
  const hit = c.filter((w) => g.has(w));
  return { matched: hit.length, total: c.length, words: hit };
}

const isStrong = (s) => s.matched >= 2 || (s.total === 1 && s.matched === 1 && s.words[0].length >= 5);
const isPossible = (s) => s.matched >= 1 && s.words.some((w) => w.length >= 5);

// Sales groups are named "<Prospect> X Neurogrowth" (or "... Neurogrowth Prospectos").
// None of the 52 client groups matched by hand used that shape. A one-word
// match on one is a shared surname, not a client: never ask about it. A strong
// (two-word) match still counts, for a prospect who became a client.
const SALES_NAME = /\bx\s+neuro|neuro\w*\s+prospect/i;

// groups:  wa.groups rows { group_id, name, monitored, client_dashboard_id, created_at }
// clients: active portal clients { id, client_name }
// askSince: only groups first seen at or after this instant become questions.
function planGroupMatches(groups, clients, askSince) {
  const covered = new Set(groups.filter((g) => g.monitored && g.client_dashboard_id).map((g) => g.client_dashboard_id));
  const sinceMs = askSince ? new Date(askSince).getTime() : 0;
  const auto = []; const ask = [];
  for (const g of groups) {
    if (g.monitored || g.client_dashboard_id) continue;
    const scored = clients
      .map((c) => ({ client: c, s: scorePair(g.name, c.client_name) }))
      .filter((x) => x.s.matched > 0)
      .sort((a, b) => b.s.matched - a.s.matched || (b.s.matched / b.s.total) - (a.s.matched / a.s.total));
    const strong = scored.filter((x) => isStrong(x.s));
    const isNew = new Date(g.created_at || 0).getTime() >= sinceMs;
    if (strong.length === 1 && !covered.has(strong[0].client.id)) {
      auto.push({ group: g, client: strong[0].client, words: strong[0].s.words });
      covered.add(strong[0].client.id); // one automatic group per client per run
      continue;
    }
    if (!isNew) continue;
    const options = (strong.length ? strong : SALES_NAME.test(g.name || '') ? [] : scored.filter((x) => isPossible(x.s))).slice(0, 3);
    if (!options.length) continue;
    const why = strong.length > 1 ? 'more than one client matches'
      : strong.length === 1 ? 'that client already has a group on'
      : 'only one word matches';
    ask.push({ group: g, options: options.map((o) => ({ client: o.client, words: o.s.words })), why });
  }
  return { auto, ask };
}

// Active clients with no group on (the weekly reminder line). The internal
// NeuroGrowth dashboards are not clients with a group.
function clientsWithoutGroup(groups, clients) {
  const covered = new Set(groups.filter((g) => g.monitored && g.client_dashboard_id).map((g) => g.client_dashboard_id));
  return clients.filter((c) => !covered.has(c.id) && !/^\s*neurogrowth\b/i.test(c.client_name || ''));
}

const clean = (s) => String(s || '').replace(/[—–]/g, ',').replace(/\s+/g, ' ').trim();

function formatAutoDm(auto) {
  if (!auto.length) return null;
  const lines = auto.map((a) => `• *${clean(a.group.name)}* → ${clean(a.client.client_name)}`);
  return `🟢 *WhatsApp: ${auto.length === 1 ? 'grupo nuevo activado' : `${auto.length} grupos nuevos activados`}*\n${lines.join('\n')}\n` +
    'Max ya escucha estos grupos. Si alguno no es del cliente, avísale a Claude para apagarlo.';
}

function formatAskDm(item) {
  const opts = item.options.map((o, i) => `${i === 0 ? '✅' : '•'} ${clean(o.client.client_name)}`).join('\n');
  const reason = { 'more than one client matches': 'coincide con más de un cliente',
    'that client already has a group on': 'ese cliente ya tiene un grupo activo',
    'only one word matches': 'solo coincide una palabra' }[item.why] || item.why;
  return `❓ *WhatsApp: ¿este grupo es de un cliente?*\n*${clean(item.group.name)}*\nPosible: (${reason})\n${opts}\n` +
    `Reacciona ✅ para activarlo con *${clean(item.options[0].client.client_name)}*, o ❌ para dejarlo apagado.`;
}

function formatWithoutGroup(list) {
  if (!list.length) return null;
  return `📋 *WhatsApp: clientes activos sin grupo escuchado* (${list.length})\n${list.map((c) => `• ${clean(c.client_name)}`).join('\n')}\n` +
    'Si tienen grupo y el nombre no dice "Flywheel" ni "Neurogrowth", avísale a Claude para agregarlo.';
}

module.exports = { GENERIC, SALES_NAME, fold, words, scorePair, isStrong, isPossible, planGroupMatches, clientsWithoutGroup, formatAutoDm, formatAskDm, formatWithoutGroup };
