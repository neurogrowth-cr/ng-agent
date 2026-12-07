// Who reads what in the portal database through Max's free SQL tools
// (query_portal_db, search_portal_schema, list_portal_tables,
// describe_portal_table). Pure: no network, no Slack.
//
// Decided 2026-12-07 (strategy plan of record): the whole team gets free SQL
// on the portal, but not finances and not keys. The dash keeps a read-only
// copy of the portal for that: schema `ask`, one view per table with the same
// name and columns, minus every finance table and column and every key,
// secret, token or login. The role `ask_readonly` can read that copy and
// nothing else.
//
//   - Ron, and Max's own scheduled and internal checks (no user), keep the
//     full read-only role on `public`.
//   - Everyone else on the team reads the copy.

const FULL = 'full';
const TEAM = 'team';

// Max's own jobs call the model with no user: they keep full access.
function portalTargetFor(userId, ronId) {
  if (!userId) return FULL;
  return userId === ronId ? FULL : TEAM;
}

// The schema the schema tools list and describe for a target.
function schemaFor(target) {
  return target === TEAM ? 'ask' : 'public';
}

// The copy has the same table names in schema `ask`, and its role's search
// path is `ask`, so a recipe written with `public.` prefixes must drop them.
// A `public.` inside a string literal is left alone.
function stripPublicQualifier(sql) {
  if (typeof sql !== 'string') return sql;
  let out = '';
  let i = 0;
  while (i < sql.length) {
    const ch = sql[i];
    if (ch === "'") {
      // Copy a string literal as it is ('' is an escaped quote).
      let j = i + 1;
      while (j < sql.length) {
        if (sql[j] === "'" && sql[j + 1] === "'") { j += 2; continue; }
        if (sql[j] === "'") { j++; break; }
        j++;
      }
      out += sql.slice(i, j);
      i = j;
      continue;
    }
    const m = /^"?public"?\s*\.\s*/i.exec(sql.slice(i));
    const prev = i > 0 ? sql[i - 1] : ' ';
    if (m && !/[\w$."]/.test(prev)) {
      i += m[0].length;
      continue;
    }
    out += ch;
    i++;
  }
  return out;
}

// What a team member sees when the copy says a table or column does not exist.
const TEAM_MISSING_HINT =
  'This table or column is not in the team\'s copy of the portal: finances (payments, revenue, prices, Stripe) and keys, secrets, tokens and logins are left out on purpose. ' +
  'Tell the person it is not available to them and that Ron can look; never guess the value.';

// Postgres: undefined table (42P01) or undefined column (42703).
function isMissingObjectError(e) {
  return Boolean(e && (e.code === '42P01' || e.code === '42703'));
}

module.exports = { FULL, TEAM, portalTargetFor, schemaFor, stripPublicQualifier, TEAM_MISSING_HINT, isMissingObjectError };
