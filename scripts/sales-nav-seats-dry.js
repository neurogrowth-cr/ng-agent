#!/usr/bin/env node
// Dry run of the Sales Navigator seat watch (lib/salesNavSeats.js). Reads the
// provider's real sheet with Max's Google login and the portal with Max's
// read-only key, and prints the DM, the channel board and the two escalation
// messages Max would send. It
// posts nothing and writes nothing.
//
//   node scripts/sales-nav-seats-dry.js                    what Max sees now
//   node scripts/sales-nav-seats-dry.js --plus-days 5      as if 5 days had passed
//   node scripts/sales-nav-seats-dry.js --at 2026-12-14T08:10:00-06:00
//
// Activation links are printed as <link> so a terminal log never holds them.
require('dotenv').config();
const fs = require('fs');
const { google } = require('googleapis');
const { Client } = require('pg');
const S = require('../lib/salesNavSeats');

function arg(name) {
  const i = process.argv.indexOf(name);
  return i === -1 ? null : process.argv[i + 1];
}

function googleAuth() {
  const credentials = process.env.GOOGLE_CREDENTIALS ? JSON.parse(process.env.GOOGLE_CREDENTIALS) : JSON.parse(fs.readFileSync('./credentials.json'));
  const token = process.env.GOOGLE_TOKEN ? JSON.parse(process.env.GOOGLE_TOKEN) : JSON.parse(fs.readFileSync('./token.json'));
  const { client_id, client_secret } = credentials.installed;
  const auth = new google.auth.OAuth2(client_id, client_secret, 'http://localhost:3000/callback');
  auth.setCredentials(token);
  return auth;
}

(async () => {
  // An argument this script does not know must stop it: a simulated clock that
  // is silently ignored reads as "everything is fine".
  const args = process.argv.slice(2);
  for (let i = 0; i < args.length; i += 2) {
    if (!['--plus-days', '--at'].includes(args[i]) || args[i + 1] == null) {
      console.error(`Argumento no reconocido: ${args[i]}. Use --plus-days <días> o --at <fecha ISO>.`);
      process.exit(2);
    }
  }
  const at = arg('--at');
  const plus = arg('--plus-days');
  const now = new Date(at ? at : Date.now() + (plus ? Number(plus) * 24 * 3600 * 1000 : 0));
  if (Number.isNaN(now.getTime())) { console.error('Fecha u offset no válido.'); process.exit(2); }

  const sheetId = String(process.env.SN_SEAT_SHEET_ID || '').trim() || S.DEFAULT_SHEET_ID;
  const pg = new Client({ connectionString: process.env.PORTAL_READONLY_DATABASE_URL, ssl: { rejectUnauthorized: false } });
  await pg.connect();
  let summary;
  try {
    const sheetsApi = google.sheets({ version: 'v4', auth: googleAuth() });
    const [lines, clientRows] = await Promise.all([S.readSeatSheet(sheetsApi, sheetId, now), S.readSeatClients(pg)]);
    summary = S.summarizeSeats({ lines, clientRows, now });
  } finally {
    await pg.end();
  }

  const hide = (text) => text.replace(/<https:\/\/www\.linkedin\.com[^|>]*\|/g, '<link|');
  const readProblems = S.checkSeatRead(summary);
  console.log(`Totales: ${JSON.stringify(summary.totals)}`);
  if (readProblems.length) { console.log(`LECTURA ROTA (no se enviaría nada, DM a Ron): ${readProblems.join('; ')}`); process.exit(1); }

  const dm = S.formatSeatDm(summary, sheetId);
  console.log('\n===== DM =====');
  if (dm) console.log(`${hide(dm)}\n\nContrato: ${S.checkSeatPost(dm, summary, 'dm').join('; ') || 'ok'}`);
  else console.log('(día sin pendientes: no se envía DM)');

  const pg2 = new Client({ connectionString: process.env.PORTAL_READONLY_DATABASE_URL, ssl: { rejectUnauthorized: false } });
  await pg2.connect();
  let seen;
  try { seen = await S.readEscalatedKeys(pg2); } finally { await pg2.end(); }
  const esc = S.seatEscalations(summary, seen);
  console.log(`\n===== ESCALACIÓN AL CANAL (nuevos: ${esc.newChannel.length} de ${esc.channel.length}; ya avisados antes: ${seen.size} claves) =====`);
  if (esc.newChannel.length) {
    const text = S.formatSeatEscalation(summary, esc.channel, ['U09Q3BXJ18B', 'U0BAAC0KS82'], sheetId);
    console.log(`${hide(text)}\n\nContrato: ${S.checkSeatPost(text, summary, 'escalation', esc.channel.length).join('; ') || 'ok'}`);
  } else console.log('(nada nuevo: no se publica)');
  console.log(`\n===== SEGUNDO DM (nuevos: ${esc.newSecond.length} de ${esc.second.length}) =====`);
  if (esc.newSecond.length) {
    const text = S.formatSeatSecondDm(summary, esc.second, sheetId);
    console.log(`${hide(text)}\n\nContrato: ${S.checkSeatPost(text, summary, 'second', esc.second.length).join('; ') || 'ok'}`);
  } else console.log('(nada nuevo: no se envía)');

  const board = S.formatSeatBoard(summary, sheetId);
  console.log('\n===== CANAL (lunes y jueves) =====');
  console.log(`${hide(board)}\n\nContrato: ${S.checkSeatPost(board, summary, 'board').join('; ') || 'ok'}`);
})().catch((err) => { console.error(`Falló la lectura: ${err.message}`); process.exit(1); });
