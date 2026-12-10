// Who reads what through Max's free SQL tools.  Run:  node test/portal-access.test.js
//
// Decided 2026-12-07: the whole team gets free SQL on the portal without
// finances or keys, through the dash's read-only copy (schema `ask`). Ron, and
// Max's own jobs (no user), keep the full read-only role.
const pa = require('../lib/portalAccess');

let failures = 0;
function check(label, actual, expected) {
  const ok = JSON.stringify(actual) === JSON.stringify(expected);
  if (!ok) { failures++; console.error(`FAIL ${label}\n  expected: ${JSON.stringify(expected)}\n  actual:   ${JSON.stringify(actual)}`); }
  else console.log(`ok   ${label}`);
}

const RON = 'U_RON';
check('Ron reads the full portal', pa.portalTargetFor(RON, RON), 'full');
check("Max's own jobs (no user) read the full portal", pa.portalTargetFor(null, RON), 'full');
check('a team member reads the copy', pa.portalTargetFor('U_SOMEONE', RON), 'team');
check('the copy lives in schema ask', pa.schemaFor('team'), 'ask');
check('the full role lists public', pa.schemaFor('full'), 'public');

check('drops a public. prefix', pa.stripPublicQualifier('select id from public.client_dashboards'), 'select id from client_dashboards');
check('drops every prefix, quoted and spaced too',
  pa.stripPublicQualifier('select * from "public"."customer_activities" a join public . customer_activity_templates t on t.id = a.template_id'),
  'select * from "customer_activities" a join customer_activity_templates t on t.id = a.template_id');
check('leaves a string literal alone', pa.stripPublicQualifier("select 'public.x' as s, 'it''s public.y' from public.t"), "select 'public.x' as s, 'it''s public.y' from t");
check('leaves a column named like it alone', pa.stripPublicQualifier('select is_public, t.public_note from t'), 'select is_public, t.public_note from t');
check('a query without prefixes is unchanged', pa.stripPublicQualifier('with x as (select 1) select * from x'), 'with x as (select 1) select * from x');

check('undefined table is a missing object', pa.isMissingObjectError({ code: '42P01' }), true);
check('undefined column is a missing object', pa.isMissingObjectError({ code: '42703' }), true);
check('a timeout is not', pa.isMissingObjectError({ code: '57014' }), false);

// A missing name is either left out on purpose or a wrong guess; the note must say which.
const err = (code, message) => ({ code, message });
check('reads the column a Postgres error names', pa.missingName(err('42703', 'column "closed_revenue" does not exist')), 'closed_revenue');
check('drops the alias in front of a column', pa.missingName(err('42703', 'column o.revenue does not exist')), 'revenue');
check('reads a table, without its schema', pa.missingName(err('42P01', 'relation "ask.payment_links" does not exist')), 'payment_links');
check('no name when the message is something else', pa.missingName(err('57014', 'canceling statement due to statement timeout')), null);
check('a finance column is left out on purpose', pa.teamMissingHint(err('42703', 'column "closed_revenue" does not exist')), pa.TEAM_LEFT_OUT_HINT);
check('a key column is left out on purpose', pa.teamMissingHint(err('42703', 'column t.prosp_api_key does not exist')), pa.TEAM_LEFT_OUT_HINT);
check('any stripe column is left out on purpose', pa.teamMissingHint(err('42703', 'column "stripe_invoice_id" does not exist')), pa.TEAM_LEFT_OUT_HINT);
check('a finance table is left out on purpose', pa.teamMissingHint(err('42P01', 'relation "payment_links" does not exist')), pa.TEAM_LEFT_OUT_HINT);
check('a wrong guess is called a wrong name, not a locked door', pa.teamMissingHint(err('42703', 'column ra.prospect_name does not exist')), pa.TEAM_WRONG_NAME_HINT);
check('a table that never existed is a wrong name', pa.teamMissingHint(err('42P01', 'relation "appointments" does not exist')), pa.TEAM_WRONG_NAME_HINT);
check('a timeout carries no note', pa.teamMissingHint(err('57014', 'canceling statement due to statement timeout')), '');
check('the wrong-name note sends Max to check the name', /describe_portal_table/.test(pa.TEAM_WRONG_NAME_HINT), true);

if (failures) { console.error(`\n${failures} failure(s)`); process.exit(1); }
console.log('\nall portal access checks passed');
