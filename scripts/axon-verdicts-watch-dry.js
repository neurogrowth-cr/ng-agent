#!/usr/bin/env node
// Dry run of the campaign verdicts liveness check (lib/axonHealth.js). Reads the
// real row AXON stamps (axon.engine_heartbeat, id 'cron:campaign_verdicts') with
// Max's own read key and prints what Max would post. It posts nothing and
// writes nothing.
//
//   node scripts/axon-verdicts-watch-dry.js                      what Max sees now
//   node scripts/axon-verdicts-watch-dry.js --plus-min 1440      as if a day had passed with no new run
//   node scripts/axon-verdicts-watch-dry.js --at 2026-12-15T08:20:00-06:00
//
// The second form is how to see the alert on purpose without touching AXON.
require('dotenv').config();
const { createClient } = require('@supabase/supabase-js');
const ax = require('../lib/axonHealth');

function arg(name) {
  const i = process.argv.indexOf(name);
  return i === -1 ? null : process.argv[i + 1];
}

(async () => {
  // An argument this script does not know must stop it: a simulated clock that
  // is silently ignored reads as "everything is fine".
  const args = process.argv.slice(2);
  for (let i = 0; i < args.length; i += 2) {
    if (!['--plus-min', '--at'].includes(args[i]) || args[i + 1] == null) {
      console.error(`Argumento no reconocido: ${args[i]}. Use --plus-min <minutos> o --at <fecha ISO>.`);
      process.exit(2);
    }
  }
  const plus = arg('--plus-min');
  const at = arg('--at');
  const now = at ? new Date(at).getTime() : Date.now() + (plus ? Number(plus) * 60 * 1000 : 0);
  if (!Number.isFinite(now)) { console.error('Fecha u offset no válido.'); process.exit(2); }

  const db = createClient(process.env.SUPABASE_URL, process.env.SUPABASE_ANON_KEY, { db: { schema: 'axon' } });
  let result;
  try {
    const { data, error } = await db.from('engine_heartbeat').select('beat_at').eq('id', ax.VERDICTS_BEAT_ID).limit(1);
    result = ax.classifyCampaignVerdicts({ data, error, now });
  } catch (err) {
    result = ax.classifyCampaignVerdicts({ thrown: err, now });
  }

  console.log(`Reloj usado: ${new Date(now).toISOString()}${at || plus ? ' (simulado)' : ''}`);
  console.log(`Última corrida de veredictos registrada por AXON: ${result.beatAt || (result.kind === 'blind' ? 'no se pudo leer' : 'ninguna')}`);
  console.log(`Veredicto: ${result.kind}${result.reason ? ` (${result.reason})` : ''}`);
  const { posts } = ax.stepVerdictsWatch({ alertedKey: null }, result);
  if (!posts.length) { console.log('Max no publicaría nada.'); return; }
  console.log('\nMax publicaría en #ng-fullfillment-ops y por DM a Ron (DRY RUN, no se envió nada):\n');
  for (const text of posts) console.log(text);
})();
