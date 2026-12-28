-- 029_guardian_conversations.sql
-- Run once against the primary Supabase project (SUPABASE_URL, ng-agent).
-- There is no migration runner in this repo; apply by hand or via the Supabase MCP.
-- Apply BEFORE setting GUARDIAN_OWNER to anything but off. While it is off (the
-- default) runGuardianOwnerCheck returns at once and never touches this table.
-- With the mode on and no table, every owner pass fails its first read, nothing
-- is told to anyone but the founder (CHECK BROKEN by DM), and no lead is written.
-- Approved by the founder 2026-12-27. The date it was applied is in
-- tasks/project-state.md.
--
-- Guardian conversation owner pilot (tasks/specs/guardian-conversation-owner.md,
-- section 8; plan-of-record UPDATE 2026-12-18). One row per conversation Max
-- carries in the pilot segment (leads of the Instagram DM ads): where the
-- conversation stands, the ficha fields Max has read so far and the exit it
-- reached. In shadow (GUARDIAN_OWNER=shadow) it is what Max WOULD have done at
-- the last lead turn: nothing was sent. Each turn is also one guardian_actions
-- row (kind `owner`, status `skipped`). No message text lives here: the ficha
-- holds short facts about the business (what it sells, to whom, what it
-- charges), never the chat.
--
-- Two columns beyond the spec's list: `shadow_slack_ts` (the DM whose thread
-- holds this conversation's shadow turns) and `segment_by` (how the lead was
-- known to be from an Instagram DM ad: the ad GHL kept, the ad field, or the
-- mark Max puts when the chat opens with an ad's button text).
--
-- Reversible: DROP TABLE guardian_conversations;

CREATE TABLE IF NOT EXISTS guardian_conversations (
  id                      uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  contact_id              text NOT NULL,
  conversation_id         text NOT NULL UNIQUE,
  opportunity_id          text,
  campaign                text,
  segment_by              text CHECK (segment_by IN ('ad', 'field', 'mark')),
  mode                    text NOT NULL DEFAULT 'shadow' CHECK (mode IN ('shadow', 'live')),
  state                   text NOT NULL DEFAULT 'qualifying' CHECK (state IN (
                            'qualifying', 'proposed', 'calendar_sent', 'booked', 'handoff_sent',
                            'handed_off', 'no_fit', 'stopped', 'human_took_over', 'waiting')),
  ficha                   jsonb NOT NULL DEFAULT '{}'::jsonb,
  confidence              integer,
  exit                    text CHECK (exit IN ('A', 'B', 'C', 'D')),
  exit_at                 timestamptz,
  calendar_asked_at       timestamptz,
  calendar_yes_message_id text,
  next_action_at          timestamptz,
  followups_sent          integer NOT NULL DEFAULT 0,
  max_messages            integer NOT NULL DEFAULT 0,
  handoff_slack_ts        text,
  handoff_acked_at        timestamptz,
  shadow_slack_ts         text,
  last_lead_message_at    timestamptz,
  last_max_message_at     timestamptz,
  created_at              timestamptz NOT NULL DEFAULT now(),
  updated_at              timestamptz NOT NULL DEFAULT now()
);

COMMENT ON TABLE guardian_conversations IS
  'Guardian conversation owner pilot: one row per conversation Max carries (state, ficha fields, exit). In shadow nothing was sent; each turn is a guardian_actions row of kind owner.';

CREATE INDEX IF NOT EXISTS guardian_conversations_contact_idx ON guardian_conversations (contact_id);
CREATE INDEX IF NOT EXISTS guardian_conversations_state_idx   ON guardian_conversations (state, updated_at);

-- RLS on. The spec says "grants to the service role only", but index.js talks
-- to this project with the ANON key (like guardian_actions, 022), so that would
-- make every read and write fail. Same policies as 022: read, insert and
-- update; rows are never removed. Grants are explicit: tables created after
-- 2026-10-30 get none by default.
ALTER TABLE guardian_conversations ENABLE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS guardian_conversations_read   ON guardian_conversations;
DROP POLICY IF EXISTS guardian_conversations_insert ON guardian_conversations;
DROP POLICY IF EXISTS guardian_conversations_update ON guardian_conversations;
CREATE POLICY guardian_conversations_read   ON guardian_conversations FOR SELECT TO anon, authenticated USING (true);
CREATE POLICY guardian_conversations_insert ON guardian_conversations FOR INSERT TO anon, authenticated WITH CHECK (true);
CREATE POLICY guardian_conversations_update ON guardian_conversations FOR UPDATE TO anon, authenticated USING (true) WITH CHECK (true);
GRANT SELECT, INSERT, UPDATE ON guardian_conversations TO anon, authenticated, service_role;
