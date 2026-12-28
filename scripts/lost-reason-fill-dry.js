#!/usr/bin/env node
// Dry run of the loss reason fill (lib/lostReasonFill.js). Reads the portal
// and REVI with Max's own keys, asks the light model, and prints the reason
// each lost or disqualified outcome would get. It writes nothing and saves no
// marker, so it can be run as often as needed.
//
//   node scripts/lost-reason-fill-dry.js              the last 14 days, as the cron
//   node scripts/lost-reason-fill-dry.js --days 150   a backfill preview
//
// Rows are printed by appointment id and outcome only: no prospect names.
require('dotenv').config();
const Anthropic = require('@anthropic-ai/sdk');
const { createClient } = require('@supabase/supabase-js');
const lr = require('../lib/lostReasonFill');

(async () => {
  const args = process.argv.slice(2);
  if (args.length && (args.length !== 2 || args[0] !== '--days' || !(Number(args[1]) >= 1))) {
    console.error('Argumento no reconocido. Use --days <número de días>.');
    process.exit(2);
  }
  const lookbackDays = args.length ? Number(args[1]) : lr.DEFAULT_LOOKBACK_DAYS;
  const anthropic = new Anthropic({ apiKey: process.env.ANTHROPIC_API_KEY });
  const max = createClient(process.env.SUPABASE_URL, process.env.SUPABASE_ANON_KEY, { auth: { persistSession: false } });
  const deps = {
    portal: createClient(process.env.PORTAL_SUPABASE_URL, process.env.PORTAL_SUPABASE_ANON_KEY, { auth: { persistSession: false } }),
    revi: createClient(process.env.SUPABASE_URL, process.env.SUPABASE_ANON_KEY, { auth: { persistSession: false }, db: { schema: 'revi' } }),
    classify: async (prompt) => {
      const r = await anthropic.messages.create({
        model: process.env.NG_AGENT_MODEL_LIGHT || 'claude-haiku-5-5',
        thinking: { type: 'disabled' },
        max_tokens: 300,
        messages: [{ role: 'user', content: prompt }],
      });
      return r.content?.[0]?.text;
    },
    hasMarker: async (key) => {
      const { data, error } = await max.from('agent_knowledge').select('key, value').eq('key', key).limit(1);
      if (error) throw new Error('agent_knowledge read failed: ' + error.message);
      return data && data.length ? lr.markerState(data[0].value) : false;
    },
    saveMarker: async () => { throw new Error('a dry run never saves'); },
    write: async () => { throw new Error('a dry run never writes'); },
  };
  const { tally, items } = await lr.run(deps, { dryRun: true, lookbackDays, maxPerRun: 500 });
  for (const it of items) {
    const what = it.lostReason ? `${it.lostReason}${it.objection ? ` / ${it.objection}` : ''}` : (it.reason || '');
    console.log(`${String(it.appointmentId).slice(0, 8)}  ${it.outcome.padEnd(12)}  ${it.status.padEnd(10)}  ${what}${it.evidence ? `  | ${it.evidence}` : ''}`);
  }
  const byReason = {};
  for (const it of items) if (it.status === 'would_fill') byReason[`${it.outcome}:${it.lostReason}`] = (byReason[`${it.outcome}:${it.lostReason}`] || 0) + 1;
  console.log('\n' + JSON.stringify(byReason, null, 1));
  console.log(lr.summaryLine(tally, true));
  // Who Max would ask (lib pickAsks). Closers are shown by their id; whether
  // each has a Slack mapping is decided in index.js (CLOSER_SLACK).
  const { asks } = lr.pickAsks(items, { slackIdFor: (id) => id });
  const perCloser = {};
  for (const a of asks) perCloser[a.closerId] = (perCloser[a.closerId] || 0) + 1;
  console.log(`Would ask the closer about ${asks.length} outcome(s): ${JSON.stringify(perCloser)}`);
  for (const a of asks) console.log(`  ${String(a.appointmentId).slice(0, 8)}  ${a.outcome}  ${a.status}  ${a.closerId}`);
})().catch((e) => { console.error(e.message); process.exit(1); });
