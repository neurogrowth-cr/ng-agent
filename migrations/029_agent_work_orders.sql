-- 029_agent_work_orders.sql
-- Run once against the primary Supabase project (SUPABASE_URL, ng-agent).
-- There is no migration runner in this repo; apply by hand or via the Supabase MCP.
-- Apply BEFORE deploying the recorder (lib/workOrders.js). With
-- WORK_ORDERS_MODE=off Max never reads or writes this table.
--
-- Agent work orders, build step 2 of the campaign loop (plan of record UPDATE
-- 2026-12-26, proposal 11.5; go for step 2 given 2026-12-27).
-- An agent may hand work to another agent only as a typed order that Max
-- writes, keeps and closes in plain code. One row per order. In shadow Max only
-- records the orders he would have created: nothing reads them, nothing is
-- sent and no agent acts on a row.
--
-- Rows hold ids, counts and states. Never a draft, a transcript, a prospect's or
-- a client's words, a financial figure or personal data. An order points at its
-- subject by id; the agent that takes it reads the source itself, as data.

CREATE TABLE IF NOT EXISTS agent_work_orders (
  id              bigserial   PRIMARY KEY,
  created_at      timestamptz NOT NULL DEFAULT now(),
  type            text        NOT NULL,
  from_agent      text        NOT NULL,
  to_agent        text        NOT NULL,
  subject_key     text        NOT NULL,          -- campaign_verdict:<campaign>:g<gate>
  subject         jsonb       NOT NULL DEFAULT '{}'::jsonb,
  source_event_id bigint      REFERENCES agent_events(id),
  owner           text,                          -- the person who owns the result
  due_at          timestamptz,
  proof           jsonb,                         -- what closed it, checked by Max in code
  spend_cap_usd   numeric(10,4),
  spent_usd       numeric(10,4),
  state           text        NOT NULL DEFAULT 'open',
  mode            text        NOT NULL DEFAULT 'shadow',
  closed_at       timestamptz,
  close_reason    text,
  idempotency_key text        NOT NULL,
  CONSTRAINT agent_work_orders_type_check    CHECK (type       IN ('draft_fix','review_draft','reread')),
  CONSTRAINT agent_work_orders_from_check    CHECK (from_agent IN ('max','revi','axon','kai')),
  CONSTRAINT agent_work_orders_to_check      CHECK (to_agent   IN ('max','revi','axon','kai')),
  CONSTRAINT agent_work_orders_state_check   CHECK (state      IN ('open','done','failed','expired')),
  CONSTRAINT agent_work_orders_mode_check    CHECK (mode       IN ('shadow','live')),
  CONSTRAINT agent_work_orders_subject_size  CHECK (octet_length(subject::text) <= 4096),
  CONSTRAINT agent_work_orders_proof_size    CHECK (proof IS NULL OR octet_length(proof::text) <= 4096),
  CONSTRAINT agent_work_orders_idem_len      CHECK (char_length(idempotency_key) BETWEEN 1 AND 200)
);
-- The same verdict never becomes a second order of the same type.
CREATE UNIQUE INDEX IF NOT EXISTS agent_work_orders_idem_idx ON agent_work_orders (idempotency_key);
CREATE INDEX IF NOT EXISTS agent_work_orders_open_idx ON agent_work_orders (created_at) WHERE state = 'open';
CREATE INDEX IF NOT EXISTS agent_work_orders_subject_idx ON agent_work_orders (subject_key, created_at DESC);

-- RLS on, mirroring 026: Max uses the ANON key, so the policies name it (read,
-- insert, update, never delete), and every grant is explicit because this
-- project revokes the default grants.
-- BEFORE ANY ORDER GOES LIVE: the anon key can write this table. That is
-- acceptable while rows are a shadow record nobody acts on. An agent must not
-- act on a row until writes are limited to Max (a server-side key or a signed
-- row).
ALTER TABLE agent_work_orders ENABLE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS agent_work_orders_read   ON agent_work_orders;
DROP POLICY IF EXISTS agent_work_orders_insert ON agent_work_orders;
DROP POLICY IF EXISTS agent_work_orders_update ON agent_work_orders;
CREATE POLICY agent_work_orders_read   ON agent_work_orders FOR SELECT TO anon, authenticated USING (true);
CREATE POLICY agent_work_orders_insert ON agent_work_orders FOR INSERT TO anon, authenticated WITH CHECK (true);
CREATE POLICY agent_work_orders_update ON agent_work_orders FOR UPDATE TO anon, authenticated USING (true) WITH CHECK (true);

-- The project's default privileges still hand new tables more than read,
-- insert and update (seen when this was applied on 2026-12-27); take the rest back.
REVOKE DELETE, TRUNCATE, TRIGGER, REFERENCES ON agent_work_orders FROM anon, authenticated;
GRANT SELECT, INSERT, UPDATE ON agent_work_orders TO anon, authenticated, service_role;
GRANT USAGE, SELECT ON SEQUENCE agent_work_orders_id_seq TO anon, authenticated, service_role;
