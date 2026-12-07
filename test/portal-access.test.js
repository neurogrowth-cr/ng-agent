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

if (failures) { console.error(`\n${failures} failure(s)`); process.exit(1); }
console.log('\nall portal access checks passed');
