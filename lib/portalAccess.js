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

// What the copy leaves out on purpose (the dash migration
// 20261207160000_ask_team_mirror.sql is the list; keep the two in step).
const LEFT_OUT_TABLES = new Set([
  'admin_ask_log', 'agent_activity', 'billing_subscriptions', 'build_release_onboarding', 'calendly_analytics',
  'calendly_bookings', 'catalog_rungs', 'closer_month_scorecard', 'closer_month_unattributed', 'customer_closing_data',
  'customer_closing_data_files', 'customer_onboarding', 'flywheel_ai_onboarding_questions_backup_v1',
  'forbidden_topics_backup_20260930', 'ghl_webhook_deliveries', 'global_settings', 'gmail_messages',
  'iclosed_webhook_deliveries', 'onboarding_file_uploads', 'onboarding_links', 'payment_links', 'pricing_tiers',
  'prosp_conversation_messages_dedupe_20261001', 'prosp_webhook_logs', 'reservation_email_templates',
  'reservation_links', 'reservation_payments', 'reservation_terms', 'admin_ask_conversations',
]);
const LEFT_OUT_COLUMNS = new Set([
  'prosp_api_key', 'prosp_webhook_secret', 'ghl_api_key', 'webhook_secret', 'webhook_url', 'access_token_ciphertext',
  'refresh_token_ciphertext', 'token_auth_tag', 'token_iv', 'key_hint', 'token', 'sales_process', 'onboarding_draft',
  'file_url', 'stripe_customer_id', 'stripe_subscription_id', 'stripe_price_id', 'stripe_price_lookup_key',
  'current_period_end', 'has_default_payment_method', 'price_amount', 'price_currency', 'proposed_value',
  'closed_revenue', 'estimated_value', 'raw_payload', 'request_snapshot', 'response_snapshot', 'revenue',
]);

// Told when the missing name IS one of those: stop, it is on purpose.
const TEAM_LEFT_OUT_HINT =
  'This one is left out of the team\'s copy of the portal on purpose: finances (payments, revenue, prices, Stripe) and keys, secrets, tokens and logins are not in it. ' +
  'Tell the person it is not available to them and that Ron can look; never guess the value. The rest of the row is still readable: run the query again without it.';

// Told for any other missing name: a wrong guess, not a locked door. Without
// this, an honest typo read as "not available to you" (2026-12-09).
const TEAM_WRONG_NAME_HINT =
  'That name does not exist in the portal. It is not a finance or key field, so nothing is being withheld: the name is wrong. ' +
  'Check the real table and column names with describe_portal_table or search_portal_schema, then run the query again.';

// Kept for callers that have no error to read (describe_portal_table on a table with no columns).
const TEAM_MISSING_HINT =
  'If this is a finance table (payments, revenue, prices, Stripe) or holds keys, tokens or logins, it is left out of the team\'s copy on purpose: tell the person it is not available to them and that Ron can look. ' +
  'Otherwise the name is wrong: check it with search_portal_schema.';

// Postgres: undefined table (42P01) or undefined column (42703).
function isMissingObjectError(e) {
  return Boolean(e && (e.code === '42P01' || e.code === '42703'));
}

// The table or column a "does not exist" error names, lowercased, without its alias or schema.
function missingName(e) {
  const m = /(?:column|relation)\s+"?([^"\s]+?)"?\s+does not exist/i.exec(String((e && e.message) || ''));
  if (!m) return null;
  return m[1].replace(/"/g, '').split('.').pop().toLowerCase();
}

function isLeftOutName(name) {
  if (!name) return false;
  return LEFT_OUT_TABLES.has(name) || LEFT_OUT_COLUMNS.has(name) || /^stripe_/.test(name);
}

// The note a team member's failed query carries back to the model, or '' when the error is something else.
function teamMissingHint(e) {
  if (!isMissingObjectError(e)) return '';
  return isLeftOutName(missingName(e)) ? TEAM_LEFT_OUT_HINT : TEAM_WRONG_NAME_HINT;
}

module.exports = { FULL, TEAM, portalTargetFor, schemaFor, stripPublicQualifier, TEAM_MISSING_HINT, TEAM_LEFT_OUT_HINT, TEAM_WRONG_NAME_HINT, isMissingObjectError, missingName, isLeftOutName, teamMissingHint };
